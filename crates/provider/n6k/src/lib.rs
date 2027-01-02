//! A catalog that a remote n6k server serves: a plan goes there as it came.

mod client;
mod link;
mod listen;
pub mod probe;
mod rpc;
mod transaction;
mod types;
mod write;

use std::collections::{HashMap, HashSet, VecDeque};
use std::io::Cursor;
use std::sync::{Arc, Mutex, RwLock};

use arrow::datatypes::Schema;
use arrow::ipc::reader::StreamReader;
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use futures::{StreamExt, TryStreamExt};
use n6k_fusion_common::functions;
use n6k_fusion_common::grants::{Grants, VERBS};
use n6k_fusion_common::outage::Outage;
use n6k_fusion_common::types::{self as own, Columns, Type, UNSUPPORTED_NAME};
use n6k_fusion_common::typing;
use n6k_fusion_common::wire::types::off_wire_batch;
use n6k_fusion_protocol::extension::{COMPAT_ESCAPE, COMPAT_SINGLE_ROWS};
use n6k_fusion_protocol::frame::*;
use n6k_fusion_protocol::limits::DatabaseLimits;
use n6k_fusion_protocol::plan::{self, RELATIONS, Uses};
use n6k_fusion_protocol::provider::Declared;
use n6k_fusion_protocol::provider::{
    self, Change, Commits, Context, Error, GrantSpec, Problems, Provider, ROW_ID, Rows, RpcSignature, Supported,
    Supports, Table, Unbound, Unservable, Written,
};
use n6k_fusion_protocol::substrait::proto::extensions::simple_extension_declaration::MappingType;
use n6k_fusion_protocol::substrait::proto::{Plan, ReadRel, plan_rel};
use rmpv::Value;

pub use crate::client::{Dial, Remote, RemoteError, WebSocket, Wire};
use crate::client::{Opened, Socket};
pub use crate::listen::Listener;
use crate::transaction::Transaction;
use crate::types::Column;

pub struct N6kProvider {
    remote: Arc<Remote>,
    catalog: String,
    listed: Arc<Listed>,
    grants: Arc<RwLock<Granted>>,
}

/// And as they were given, for this as it is once it is opened again.
#[derive(Default)]
struct Granted {
    grants: Grants<()>,
    specs: Vec<GrantSpec>,
}

/// As it was when it was opened.
struct Listed {
    tables: Vec<Table>,
    /// By `(schema, table)`.
    columns: HashMap<(String, String), Vec<Column>>,
    rpcs: Vec<RpcSignature>,
    unservable: Vec<Unservable>,
    relations: HashSet<&'static str>,
    asks: Asks,
    known: Mutex<Known>,
    /// Whether it reads a LIKE's `compat_escape`.
    escapes: bool,
}

/// How the remote is asked of functions.
#[derive(Clone, Copy, PartialEq)]
enum Asks {
    Supports,
    HasFunction,
    Nothing,
}

/// What the remote has said of functions.
#[derive(Default)]
struct Known {
    /// Whether it has each, by Substrait's bare names.
    functions: HashMap<String, bool>,
    /// What it knows a function as, where it does not go by Substrait's name.
    renamed: HashMap<&'static str, &'static str>,
}

fn bare(name: &str) -> String {
    typing::options::bare(name).to_ascii_lowercase()
}

impl Listed {
    /// Asks the remote of those of `functions` it was not asked of yet.
    async fn ask(&self, remote: &Arc<Remote>, catalog: &str, functions: &[String]) -> Result<(), Error> {
        let mut unknown: Vec<String> = {
            let known = self.known.lock().expect("known lock poisoned");
            functions.iter().map(|name| bare(name)).filter(|name| !known.functions.contains_key(name)).collect()
        };
        unknown.sort_unstable();
        unknown.dedup();
        if unknown.is_empty() || self.asks == Asks::Nothing {
            return Ok(());
        }
        let (lent, opened) = remote.lend_to_client(catalog).await?;
        let (mut has, mut renamed) = (Vec::new(), Vec::new());
        if self.asks == Asks::Supports {
            let names: Vec<&str> = unknown.iter().map(String::as_str).collect();
            has = supported(&lent, opened.ns, "functions", &names).await?;
        } else {
            for name in &unknown {
                let (is_there, called) = called(&lent, opened.ns, name).await?;
                has.push(is_there);
                renamed.extend(called);
            }
        }
        let mut known = self.known.lock().expect("known lock poisoned");
        known.functions.extend(unknown.into_iter().zip(has));
        known.renamed.extend(renamed);
        Ok(())
    }

    /// `None` where the remote was not asked.
    fn has(&self, name: &str) -> Option<bool> {
        self.known.lock().expect("known lock poisoned").functions.get(&bare(name)).copied()
    }
}

impl N6kProvider {
    /// Connects, and opens `catalog`. Nothing of it is granted yet.
    pub async fn open(remote: &Arc<Remote>, catalog: &str) -> Result<Self, RemoteError> {
        let (lent, opened) = remote.lend(catalog).await?;
        let listed = match fetch_listing(&lent, &opened).await {
            Ok(listed) => listed,
            Err(_) if lent.is_lost() => {
                let lost = Err(lent.lost());
                remote.note(catalog, &lost);
                return lost;
            }
            Err(error) => {
                // One that was open already may have gone since, which a request does not tell apart from other errors.
                lent.open_afresh(catalog).await?;
                return Err(RemoteError::Unexpected(error.to_string()));
            }
        };
        let (remote, catalog) = (Arc::clone(remote), catalog.to_owned());
        Ok(Self { remote, catalog, listed: Arc::new(listed), grants: Arc::default() })
    }

    pub fn outage(&self) -> Arc<Outage> {
        self.remote.outage(&self.catalog)
    }

    fn grants(&self) -> Grants<()> {
        self.grants.read().expect("grants lock poisoned").grants.clone()
    }

    /// Its grants, over what is listed now; `before` is what clients knew.
    fn fit(&self, specs: Vec<GrantSpec>, before: &[Table]) -> Problems {
        let Listed { tables, rpcs, unservable, .. } = &*self.listed;
        let (grants, problems) =
            Grants::new(tables, rpcs, unservable, specs.clone(), before, |_, spec| match (&spec.filter, &spec.check) {
                (None, None) => Ok(()),
                _ => Err("has a filter, which a table of a remote n6k server takes none of".to_owned()),
            });
        *self.grants.write().expect("grants lock poisoned") = Granted { grants, specs };
        problems
    }
}

/// What answers a request that is only asked: its headers.
async fn asked(socket: &Socket, ns: i64, op: i64, fields: Vec<(&str, Value)>) -> Result<Vec<Header>, Error> {
    socket.request(ns, op, fields).await.map(|(headers, _)| headers)
}

fn comment_of(row: &Header) -> Option<String> {
    row.str("comment").filter(|comment| !comment.is_empty()).map(str::to_owned)
}

async fn fetch_listing(socket: &Socket, opened: &Opened) -> Result<Listed, Error> {
    let answers = asked(socket, opened.ns, OP_TABLES_LIST, vec![("table_functions", true.into())]).await?;
    let lists: Vec<_> = answers.iter().filter_map(|header| header.get("tables")?.as_array()).collect();
    if lists.is_empty() {
        return Err(RemoteError::unexpected("no tables").into());
    }
    let mut to_describe = VecDeque::new();
    for row in lists.into_iter().flatten() {
        let row = row.as_map().ok_or_else(|| RemoteError::unexpected("a row of tables that is no map"))?;
        let row = Header::of(row.clone());
        let name = row.str("name").ok_or_else(|| RemoteError::unexpected("a table without a name"))?.to_owned();
        to_describe.push_back((row.str("schema").unwrap_or("main").to_owned(), name, row));
    }
    let (mut tables, mut columns, mut unservable) = (Vec::new(), HashMap::new(), Vec::new());
    for (schema, name, row) in to_describe {
        let of = vec![("schema", schema.as_str().into()), ("table", name.as_str().into())];
        let (_, arrow) = socket.request(opened.ns, OP_TABLE_SCHEMA, of).await?;
        let remote = StreamReader::try_new(Cursor::new(arrow), None).map_err(RemoteError::unexpected)?.schema();
        let served = remote
            .fields()
            .iter()
            .map(|field| Column::of(field).map_err(|error| own::ColumnError { column: field.name().clone(), error }));
        let served = match served.collect::<Result<Vec<_>, _>>() {
            Ok(served) => served,
            Err(error) => {
                let told = "its schema has a type that is not supported".to_owned();
                unservable.push(Unservable { schema, name, is_rpc: false, why: error.to_string(), told });
                continue;
            }
        };
        let verbs = row.strings("verbs");
        let comments = row.get("column_comments").and_then(Value::as_map).into_iter().flatten();
        let comments = comments.filter_map(|(column, comment)| Some((column.as_str()?, comment.as_str()?)));
        let comments = comments.filter(|(_, comment)| !comment.is_empty());
        let unique = row.get("unique_keys").and_then(|keys| keys.as_array()).into_iter().flatten();
        let names = |key: &Value| key.as_array()?.iter().map(|c| c.as_str().map(str::to_owned)).collect();
        let unique = unique.map(names).collect::<Option<Vec<Vec<String>>>>();
        tables.push(Table {
            catalog: None,
            schema: schema.clone(),
            name: name.clone(),
            columns: Arc::clone(types::served(&served).arrow()),
            primary_keys: row.strings("primary_keys"),
            unique_keys: unique.ok_or_else(|| RemoteError::unexpected("a unique key that is not names"))?,
            row_ids: row.bool("row_ids").unwrap_or(true) && !served.iter().any(|c| c.name.eq_ignore_ascii_case(ROW_ID)),
            // A remote that does not say, such as DuckDB's, reads what it holds.
            reading_can_fail: row.bool("reading_can_fail").unwrap_or(false),
            refused: Vec::new(),
            comment: comment_of(&row),
            column_comments: comments.map(|(column, comment)| (column.to_owned(), comment.to_owned())).collect(),
            verbs: VERBS.into_iter().filter(|verb| verbs.iter().any(|v| v == verb)).map(str::to_owned).collect(),
        });
        columns.insert((schema, name), served);
    }
    let mut rpcs = Vec::new();
    let functions = answers.iter().filter_map(|header| header.get("table_functions")?.as_array()).flatten();
    for row in functions {
        let row = row.as_map().ok_or_else(|| RemoteError::unexpected("a row of table_functions that is no map"))?;
        let row = Header::of(row.clone());
        let name = row.str("name").ok_or_else(|| RemoteError::unexpected("a function without a name"))?.to_owned();
        let schema = row.str("schema").unwrap_or("main").to_owned();
        match rpc::params(&row) {
            Ok(params) => rpcs.push(RpcSignature { schema, name, params, comment: comment_of(&row) }),
            Err(why) => {
                let told = "its parameters are not supported".to_owned();
                unservable.push(Unservable { schema, name, is_rpc: true, why, told });
            }
        }
    }
    let has = |capability: &str| opened.capabilities.iter().any(|c| c == capability);
    let (mut relations, asks): (HashSet<_>, _) = if has(CAP_SUPPORTS) {
        let has = supported(socket, opened.ns, "relations", RELATIONS).await?;
        (RELATIONS.iter().copied().zip(has).filter(|(_, yes)| *yes).map(|(name, _)| name).collect(), Asks::Supports)
    } else {
        // It does not say which: one that lacks a relation refuses it when it is sent.
        let relations = RELATIONS.iter().copied().filter(|name| *name != "crossing.Granted").collect();
        (relations, if has("has_function") { Asks::HasFunction } else { Asks::Nothing })
    };
    if !has(COMPAT_SINGLE_ROWS) {
        relations.remove("crossing.Compat");
    }
    if !has("rpc_signatures") {
        rpcs.clear();
    }
    Ok(Listed {
        tables,
        columns,
        rpcs,
        unservable,
        relations,
        asks,
        known: Mutex::default(),
        escapes: has(COMPAT_ESCAPE),
    })
}

/// Whether the remote supports each of `names`, which are of `SUPPORTS`'s `key`.
async fn supported(socket: &Socket, ns: i64, key: &str, names: &[&str]) -> Result<Vec<bool>, Error> {
    let answers = asked(socket, ns, OP_SUPPORTS, vec![(key, strings(names))]).await?;
    let each = answers.iter().find_map(|header| header.get(key)?.as_array()).map_or(&[][..], Vec::as_slice);
    let each = each.iter().map(Value::as_bool).collect::<Option<Vec<_>>>();
    let each = each.filter(|each| each.len() == names.len());
    each.ok_or_else(|| RemoteError::unexpected(format!("{key} that are not an answer to each")).into())
}

/// Whether a remote that does not know `SUPPORTS` has the function `name`, and what it knows it as. It goes by DuckDB's
/// names, but for those a client sends without asking, and has no more than `functions` lists.
async fn called(socket: &Socket, ns: i64, name: &str) -> Result<(bool, Option<(&'static str, &'static str)>), Error> {
    let mut calls = functions::calls();
    calls.retain(|(_, substrait, _)| *substrait == name);
    if calls.is_empty() {
        return Ok((functions::has_substrait(name), None));
    }
    let mut has = (false, None);
    for (own, substrait, args) in calls {
        let args: Vec<String> = args.iter().map(Type::to_string).collect();
        let ask = vec![("name", own.into()), ("args", strings(&args))];
        let answers = asked(socket, ns, OP_HAS_FUNCTION, ask).await?;
        if answers.iter().any(|header| header.bool("exists") == Some(true)) {
            has.0 = true;
            // An operator goes by Substrait's name there too.
            let is_word = own.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
            if is_word && own != substrait && own != "count_star" {
                has.1 = Some((substrait, own));
            }
        }
    }
    Ok(has)
}

#[async_trait]
impl Provider for N6kProvider {
    fn tables(&self) -> Vec<Table> {
        self.grants().shown(self.listed.tables.clone())
    }

    fn unservable(&self) -> Vec<Unservable> {
        self.grants().unservable()
    }

    /// Of tables and verbs alone: a filter is for the remote to have, or for whoever serves this.
    async fn set_grants(&self, grants: Vec<GrantSpec>) -> Result<Problems, Error> {
        let before = self.tables();
        Ok(self.fit(grants, &before))
    }

    fn rpcs(&self) -> Vec<RpcSignature> {
        self.grants().callable(self.listed.rpcs.clone())
    }

    /// One that has none refuses what would need them itself: the protocol does not say which do.
    fn commits(&self) -> Commits {
        Commits::Transactions
    }

    fn limits(&self) -> Vec<Arc<DatabaseLimits>> {
        Vec::new()
    }

    /// An error too where the remote does not serve it: that may be for a while.
    async fn reopened(&self) -> Result<Option<(Arc<dyn Provider>, Problems)>, Error> {
        let opened = Self::open(&self.remote, &self.catalog).await?;
        let specs = self.grants.read().expect("grants lock poisoned").specs.clone();
        let problems = opened.fit(specs, &self.tables());
        Ok(Some((Arc::new(opened), problems)))
    }

    /// A type the remote lacks is refused when it is sent. One that cannot be asked is taken to have what it has not
    /// spoken of: the read that is then sent says why it cannot be reached.
    async fn supports(&self, asked: &Supports) -> Supported {
        let is_told = self.listed.ask(&self.remote, &self.catalog, &asked.functions).await.is_ok();
        let has = |name: &String| self.listed.has(name).unwrap_or(!is_told);
        let known = |name: &String| name == UNSUPPORTED_NAME || name.parse::<Type>().is_ok();
        Supported {
            relations: asked.relations.iter().map(|name| self.listed.relations.contains(name.as_str())).collect(),
            functions: asked.functions.iter().map(has).collect(),
            types: asked.types.iter().map(known).collect(),
        }
    }

    fn bind(&self, _: &Context) -> Result<Option<Arc<dyn Provider>>, Unbound> {
        Ok(None)
    }

    async fn begin(&self, single_read: bool) -> Result<Box<dyn provider::Transaction>, Error> {
        let on = Transaction::new(&self.remote, &self.catalog, single_read);
        let (remote, catalog) = (Arc::clone(&self.remote), self.catalog.clone());
        Ok(Box::new(Begun { on, remote, catalog, listed: Arc::clone(&self.listed), grants: Arc::clone(&self.grants) }))
    }
}

struct Begun {
    on: Transaction,
    remote: Arc<Remote>,
    catalog: String,
    listed: Arc<Listed>,
    grants: Arc<RwLock<Granted>>,
}

impl Begun {
    fn grants(&self) -> Grants<()> {
        self.grants.read().expect("grants lock poisoned").grants.clone()
    }

    /// Reads each table as the remote is to be asked for it; the first a client may not read is `refused`.
    fn asked<'a>(&'a self, refused: &'a mut Option<Error>) -> impl FnMut(&mut ReadRel) + 'a {
        let grants = self.grants();
        move |read| {
            let names = plan::names(read);
            let granted = match &names[..] {
                [schema, table] if grants.get(schema, table, "select").is_some() => {
                    self.listed.columns.get(&(schema.clone(), table.clone()))
                }
                _ => None,
            };
            let Some(own) = granted else {
                let broken = match &names[..] {
                    [schema, table] => grants.why_broken(schema, table),
                    _ => None,
                };
                let why = broken.map(Error::invalid);
                refused.get_or_insert_with(|| why.unwrap_or_else(|| Error::refused(format!("the table {names:?}"))));
                return;
            };
            // The remote refuses a read that names another type than its own.
            let Some(columns) = &mut read.base_schema else { return };
            for (name, given) in columns.names.iter().zip(columns.r#struct.iter_mut().flat_map(|of| &mut of.types)) {
                if let Some(column) = own.iter().find(|column| column.name == *name) {
                    *given = column.remote.clone();
                }
            }
        }
    }

    /// An error if the remote does not read an option of what `uses` tells of.
    fn check_options(&self, uses: &Uses) -> Result<(), Error> {
        if !self.listed.escapes && uses.options.iter().any(|option| option == COMPAT_ESCAPE) {
            return Err(Error::not_implemented("this remote n6k server does not read a LIKE's escape character"));
        }
        Ok(())
    }

    /// Gives each function the name the remote has for it.
    fn rename(&self, declared: &mut [Declared]) {
        let known = self.listed.known.lock().expect("known lock poisoned");
        for declared in declared {
            let Some(MappingType::ExtensionFunction(function)) = &mut declared.mapping_type else { continue };
            if let Some(name) = known.renamed.get(function.name.as_str()) {
                function.name = (*name).to_owned();
            }
        }
    }

    /// Why a column `plan` gives as it is, of a type the remote has and fusion does not, cannot be read: the remote would
    /// send it as its own. `None` where that is not known.
    fn unreadable(&self, plan: &Plan) -> Option<Error> {
        let tables = |schema: &str, name: &str| {
            let own = self.listed.columns.get(&(schema.to_owned(), name.to_owned()));
            let own = own.ok_or_else(|| Error::refused(format!("the table {:?}", [schema, name])))?;
            let column = |column: &Column| typing::Column {
                name: column.name.clone(),
                of: column.data_type.clone(),
                // One the remote marks so, it refuses itself, saying more.
                unread: column.unsupported.clone().filter(|named| named != UNSUPPORTED_NAME).map(|named| {
                    own::ColumnError { column: column.name.clone(), error: own::TypeError::Unsupported(named) }
                }),
            };
            Ok(own.iter().map(column).collect())
        };
        let Some(plan_rel::RelType::Root(root)) = plan.relations.first()?.rel_type.as_ref() else { return None };
        let given = typing::Reader::new(&plan.extensions, &tables).relation(root.input.as_ref()?).ok()?;
        given.columns.into_iter().find_map(|column| column.unread).map(Error::from)
    }

    /// `plan` as the remote is to have it, whose tables a client may read.
    fn sent(&self, mut plan: Plan) -> Result<Plan, Error> {
        let mut refused = None;
        let uses = plan::walk(&mut plan, self.asked(&mut refused))?;
        refused.map_or(Ok(()), Err)?;
        self.check_options(&uses)?;
        self.rename(&mut plan.extensions);
        Ok(plan)
    }
}

/// `first`, and those that come after it, as they are here.
fn served(first: RecordBatch) -> Result<(Columns, RecordBatch), Error> {
    let first = off_wire_batch(&first).map_err(RemoteError::unexpected)?;
    let columns = Columns::try_from(first.schema_ref().as_ref())?.supported()?;
    let first = columns.fit(&first)?;
    Ok((columns, first))
}

fn fitted(batch: &RecordBatch, columns: &Columns) -> Result<RecordBatch, Error> {
    let batch = off_wire_batch(batch).map_err(RemoteError::unexpected)?;
    if batch.num_columns() != columns.arrow().fields().len() {
        return Err(RemoteError::unexpected("rows of another width than those before").into());
    }
    Ok(columns.fit(&batch)?)
}

#[async_trait]
impl provider::Transaction for Begun {
    /// Without columns, where the remote answers with no rows: it does not say which they would have.
    async fn read(&mut self, plan: Plan) -> Result<Rows, Error> {
        if let Some(unread) = self.unreadable(&plan) {
            return Err(unread);
        }
        let mut batches = self.on.read(self.sent(plan)?).await?;
        let Some(first) = batches.try_next().await? else {
            return Ok(Rows { schema: Arc::new(Schema::empty()), batches: futures::stream::empty().boxed() });
        };
        let (columns, first) = served(first)?;
        let schema = Arc::clone(columns.arrow());
        let rest = batches.map(move |batch| fitted(&batch?, &columns));
        Ok(Rows { schema, batches: futures::stream::iter([Ok(first)]).chain(rest).boxed() })
    }

    async fn write(&mut self, change: Change) -> Result<Written, Error> {
        write::write(self, change).await
    }

    async fn call(&mut self, schema: &str, name: &str, args: Vec<(String, Value)>) -> Result<Rows, Error> {
        let callable = self.grants().callable(self.listed.rpcs.clone());
        let rpc = callable.iter().find(|rpc| rpc.schema == schema && rpc.name == name);
        let rpc = rpc.ok_or_else(|| Error::refused(format!("the function {schema}.{name}")))?;
        rpc::call(&self.remote, &self.catalog, rpc, args).await
    }

    async fn commit(self: Box<Self>) -> Result<(), Error> {
        self.on.commit().await
    }

    async fn rollback(self: Box<Self>) {}
}
