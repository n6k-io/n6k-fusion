//! The host's SQL, planned by DataFusion over the tables a `Core` serves, and written as the Substrait a client sends.

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::catalog::memory::{MemoryCatalogProvider, MemorySchemaProvider};
use datafusion::catalog::{CatalogProvider, TableProvider};
use datafusion::common::config::{ConfigOptions, Dialect};
use datafusion::common::tree_node::TreeNode;
use datafusion::common::{DFSchemaRef, TableReference};
use datafusion::datasource::empty::EmptyTable;
use datafusion::error::DataFusionError;
use datafusion::execution::{SessionState, SessionStateBuilder};
use datafusion::logical_expr::dml::InsertOp;
use datafusion::logical_expr::{DmlStatement, Expr, LogicalPlan, Projection, WriteOp};
use datafusion::prelude::SessionContext;
use datafusion::sql::parser::{DFParserBuilder, Statement};
use datafusion::sql::sqlparser::ast;
use datafusion::sql::sqlparser::dialect::dialect_from_str;
use datafusion::sql::sqlparser::tokenizer::{Token, TokenWithSpan, Tokenizer};
use datafusion_substrait::logical_plan::producer::{
    DefaultSubstraitProducer, SubstraitProducer, to_substrait_plan, to_substrait_rex,
};
use n6k_fusion_common::types::{Columns, to_substrait};
use n6k_fusion_core::{Core, Lent};
use n6k_fusion_crossing::error::LinkError;
use n6k_fusion_crossing::sql::{Planned, Sql};
use n6k_fusion_protocol::extension::Verb;
use n6k_fusion_protocol::plan;
use n6k_fusion_protocol::provider::{Change, Declared, Provider, ROW_ID, Source, Table, Write};
use n6k_fusion_protocol::substrait::proto::r#type::{Nullability, Struct};
use n6k_fusion_protocol::substrait::proto::{self, NamedStruct, ReadRel, Rel, plan_rel};

use crate::names::Hidden;
use crate::{arithmetic, functions, joins, metadata, names, unnested, using};

/// The schema a name without one is of.
pub const SCHEMA: &str = "main";

/// Plans the SQL clients send.
pub struct Planner;

#[async_trait]
impl Sql for Planner {
    async fn plan(
        &self,
        sql: &str,
        core: &Core,
        gone: &[(String, String)],
        default: Option<&str>,
    ) -> Result<(Planned, Vec<String>), LinkError> {
        let mut statements = statements(sql, Dialect::DuckDB)?;
        match (statements.pop(), statements.is_empty()) {
            (Some(statement), true) => plan(core, gone, default, statement, Dialect::DuckDB).await,
            (None, _) => Err(LinkError::invalid_input("there is no statement")),
            _ => Err(LinkError::invalid_input("this is more than one statement: send one statement at a time")),
        }
    }
}

/// The words of `tokens` before anything else, but for `skipped`.
pub fn is_said(tokens: &[Token], words: &[&str], skipped: &[&str]) -> bool {
    let mut words = words.iter();
    let mut wanted = words.next();
    for token in tokens {
        let (Token::Word(word), Some(next)) = (token, wanted) else { break };
        let is = |of: &&str| word.quote_style.is_none() && word.value.eq_ignore_ascii_case(of);
        if is(next) {
            wanted = words.next();
        } else if !skipped.iter().any(is) {
            break;
        }
    }
    wanted.is_none()
}

/// How many tokens may follow each other with no comma between them, those around a parenthesis included. A plan is as
/// deep as such a chain is long (`1 + 1 + 1`, which the parser does not limit): what walks it recurses, and takes far longer the deeper it is.
const MAX_CHAIN: usize = 1_000;

/// An error for SQL whose plan could be too deep to walk.
pub fn refuse_deep(tokens: &[TokenWithSpan]) -> Result<(), LinkError> {
    // Of each parenthesis that is open: how long the chain is, and how much of it a comma does not end.
    let mut open = vec![(0, 0)];
    for token in tokens.iter().map(|of| &of.token) {
        let is_nested = open.len() > 1;
        let (chain, kept) = open.last_mut().expect("the outermost is never closed");
        match token {
            Token::Whitespace(_) => {}
            Token::Comma => *chain = *kept,
            Token::SemiColon => open = vec![(0, 0)],
            Token::LParen | Token::LBracket | Token::LBrace => {
                *chain += 1;
                let chain = *chain;
                open.push((chain, chain));
            }
            Token::RParen | Token::RBracket | Token::RBrace if is_nested => drop(open.pop()),
            token => {
                *chain += 1;
                let deepens = ["UNION", "INTERSECT", "EXCEPT", "MINUS", "JOIN"];
                *kept += usize::from(deepens.iter().any(|word| is_said(std::slice::from_ref(token), &[word], &[])));
            }
        }
        if open.last().is_some_and(|(chain, _)| *chain > MAX_CHAIN) {
            let message = format!("this SQL nests too deeply: at most {MAX_CHAIN} words and signs without a comma");
            return Err(LinkError::invalid_input(message));
        }
    }
    Ok(())
}

/// What `statement` is, if its text may hold a secret, which an error of the parser would quote.
pub fn may_hold_a_secret(statement: &[Token]) -> Option<&'static str> {
    [("ATTACH", &["ATTACH"][..]), ("DETACH", &["DETACH"]), ("CREATE SECRET", &["CREATE", "SECRET"])]
        .into_iter()
        .find(|(_, words)| is_said(statement, words, &["OR", "REPLACE", "PERSISTENT", "TEMPORARY", "TEMP"]))
        .map(|(said, _)| said)
}

/// An error for what the parser would take for something else, or whose error would quote a secret. DuckDB's POSITIONAL
/// JOIN is put as `OUTER APPLY`, which the parser reads and `joins` takes for it.
fn refuse_unread(tokens: &mut [TokenWithSpan], dialect: Dialect) -> Result<(), LinkError> {
    let read: Vec<usize> = (0..tokens.len()).filter(|&at| !matches!(tokens[at].token, Token::Whitespace(_))).collect();
    let refused = |what: &str| Err(LinkError::not_implemented(format!("n6k-fusion does not serve {what}")));
    for at in read.split(|&at| tokens[at].token == Token::SemiColon).collect::<Vec<_>>() {
        let statement: Vec<Token> = at.iter().map(|&at| tokens[at].token.clone()).collect();
        if let Some(said) = may_hold_a_secret(&statement) {
            return refused(said);
        }
        // It would be read as an alias, and the join as one of every row with every other.
        let positional = |at: usize| {
            is_said(&statement[at..], &["POSITIONAL", "JOIN"], &[])
                && !(at > 0 && is_said(&statement[at - 1..at], &["AS"], &[]))
        };
        let positional: Vec<usize> = (0..statement.len()).filter(|&at| positional(at)).collect();
        if dialect != Dialect::DuckDB {
            match positional.is_empty() {
                true => continue,
                false => return refused("POSITIONAL JOIN"),
            }
        }
        if (0..statement.len()).any(|at| is_said(&statement[at..], &["OUTER", "APPLY"], &[])) {
            return refused("OUTER APPLY");
        }
        for first in positional {
            tokens[at[first]].token = Token::make_keyword("OUTER");
            tokens[at[first + 1]].token = Token::make_keyword("APPLY");
        }
    }
    Ok(())
}

/// The statements of `sql`, to be planned in the same dialect.
pub fn statements(sql: &str, dialect: Dialect) -> Result<Vec<Statement>, LinkError> {
    let options = ConfigOptions::default();
    let parsed = dialect_from_str(dialect)
        .ok_or_else(|| LinkError::invalid_input(format!("the SQL dialect {dialect} is not known")))?;
    let tokens = Tokenizer::new(parsed.as_ref(), sql).tokenize_with_location();
    let mut tokens = tokens.map_err(|e| LinkError::invalid_input(e.to_string()))?;
    refuse_deep(&tokens)?;
    refuse_unread(&mut tokens, dialect)?;
    let mut parser = DFParserBuilder::new(tokens)
        .with_dialect(parsed.as_ref())
        .with_recursion_limit(options.sql_parser.recursion_limit.get())
        .build()
        .map_err(failed)?;
    Ok(parser.parse_statements().map_err(failed)?.into())
}

pub fn failed(error: DataFusionError) -> LinkError {
    match error.find_root() {
        // Without the plan it may quote.
        DataFusionError::NotImplemented(why) => {
            LinkError::not_implemented(why.split_once(" { ").map_or(&**why, |(what, _)| what))
        }
        _ => LinkError::invalid_input(error.strip_backtrace()),
    }
}

/// The table `named` is, whose parts are all given.
pub fn found<'a>(
    tables: &'a [Table],
    gone: &[(String, String)],
    (catalog, schema, name): (&str, &str, &str),
    named: &dyn std::fmt::Display,
) -> Result<&'a Table, LinkError> {
    let found = tables
        .iter()
        .find(|table| table.catalog.as_deref() == Some(catalog) && table.schema == schema && table.name == name);
    found.ok_or_else(|| match gone.iter().find(|(gone, _)| gone == catalog) {
        Some((_, why)) => LinkError::invalid_input(why.clone()),
        None => LinkError::refused(format!("the table {named}")),
    })
}

/// `default` is the catalog of a name without one, and `gone` those that cannot be used, and why. Also the tables it
/// names, as `catalog.schema.name`.
pub async fn plan(
    core: &Core,
    gone: &[(String, String)],
    default: Option<&str>,
    mut statement: Statement,
    dialect: Dialect,
) -> Result<(Planned, Vec<String>), LinkError> {
    let mut tables = core.tables();
    let is_positional = joins::rewrite(&mut statement, dialect)?;
    unnested::rewrite(&mut statement)?;
    let lent = metadata::rewrite(&mut statement, &metadata::Shown { core, tables: &tables, gone, default })?;
    tables.extend(lent.iter().map(Lent::table));
    let tables = &tables[..];
    let writing =
        SessionStateBuilder::new().with_default_features().with_serializer_registry(Arc::new(arithmetic::Writer));
    let context = SessionContext::new_with_state(writing.build());
    let mut state = context.state();
    functions::register(&mut state).map_err(failed)?;
    let options = state.config_mut().options_mut();
    options.catalog.default_catalog = default.unwrap_or_default().to_owned();
    options.catalog.default_schema = SCHEMA.to_owned();
    options.sql_parser.dialect = dialect;
    if dialect == Dialect::DuckDB {
        options.sql_parser.default_null_ordering = "nulls_last".to_owned();
    }
    if is_positional {
        options.sql_parser.enable_subquery_sort_elimination = false;
        state.register_relation_planner(Arc::new(joins::Positional)).map_err(failed)?;
    }
    let mut named = Vec::new();
    let mut catalogs: HashMap<String, Arc<MemoryCatalogProvider>> = HashMap::new();
    let references = state.resolve_table_references(&statement).map_err(failed)?;
    for reference in &references {
        let resolved = reference.clone().resolve(default.unwrap_or_default(), SCHEMA);
        let (catalog, schema, name) = (&*resolved.catalog, &*resolved.schema, &*resolved.table);
        let table = found(tables, gone, (catalog, schema, name), reference)?;
        if !lent.iter().any(|lent| lent.is(&[catalog.to_owned()])) {
            named.push(format!("{catalog}.{schema}.{name}"));
        }
        let held = catalogs.entry(catalog.to_owned()).or_insert_with(|| {
            let held = Arc::new(MemoryCatalogProvider::new());
            context.register_catalog(catalog, Arc::clone(&held) as _);
            held
        });
        if held.schema(schema).is_none() {
            held.register_schema(schema, Arc::new(MemorySchemaProvider::new())).map_err(failed)?;
        }
        let schema = held.schema(schema).expect("registered above");
        if !schema.table_exist(name) {
            let empty: Arc<dyn TableProvider> = Arc::new(EmptyTable::new(visible(table)));
            schema.register_table(name.to_owned(), empty).map_err(failed)?;
        }
    }
    if !lent.is_empty() && !named.is_empty() {
        return Err(LinkError::not_implemented("n6k-fusion does not serve metadata and tables in one statement"));
    }
    if let ([written], true) = (&references[..], is_of_defaults(&statement)) {
        let write = write_of(tables, default.unwrap_or_default(), written)?.1;
        let change = Change { write, declared: Vec::new(), source: None, continues: false, more: false };
        return Ok((Planned::Write(Box::new(change)), named));
    }
    using::rewrite(&mut statement, &state)?;
    let hidden = names::hide(&mut statement);
    let mut planned = state.statement_to_plan(statement).await.map_err(failed)?;
    if dialect == Dialect::DuckDB {
        planned = arithmetic::divided(planned).map_err(failed)?;
    }
    let planned = state.analyzer().execute_and_check(planned, state.config_options(), |_, _| {}).map_err(failed)?;
    let default = default.unwrap_or_default();
    let planned = match planned {
        LogicalPlan::Dml(dml) => Planned::Write(Box::new(write(&state, tables, default, dml)?)),
        LogicalPlan::Ddl(_)
        | LogicalPlan::Statement(_)
        | LogicalPlan::Explain(_)
        | LogicalPlan::Analyze(_)
        | LogicalPlan::Copy(_) => {
            return Err(LinkError::not_implemented("n6k-fusion serves SELECT, INSERT, UPDATE and DELETE"));
        }
        read => Planned::Read(Box::new(substrait(&state, tables, default, &read, &hidden)?), lent),
    };
    Ok((planned, named))
}

/// `read` as Substrait, whose tables are named in full and read as the types they are served as.
fn substrait(
    state: &SessionState,
    tables: &[Table],
    default: &str,
    read: &LogicalPlan,
    hidden: &Hidden,
) -> Result<proto::Plan, LinkError> {
    let read = &arithmetic::with_series(read.clone()).map_err(failed)?;
    let mut plan = *to_substrait_plan(read, state).map_err(failed)?;
    plan::walk(&mut plan, |read| served_as(read, tables, default))?;
    // The producer names a struct's fields too, which its type says.
    if let Some(plan_rel::RelType::Root(root)) = plan.relations.first_mut().and_then(|of| of.rel_type.as_mut()) {
        root.names = hidden.restore(read.schema().fields().iter().map(|field| field.name().clone()).collect());
    }
    Ok(plan)
}

fn served_as(read: &mut ReadRel, tables: &[Table], default: &str) {
    let Some(proto::read_rel::ReadType::NamedTable(named)) = &mut read.read_type else { return };
    match named.names.len() {
        1 => drop(named.names.splice(0..0, [default.to_owned(), SCHEMA.to_owned()])),
        2 => named.names.insert(0, default.to_owned()),
        _ => {}
    }
    let [catalog, schema, name] = &named.names[..] else { return };
    let found = tables
        .iter()
        .find(|table| table.catalog.as_ref() == Some(catalog) && table.schema == *schema && table.name == *name);
    let Some(table) = found else { return };
    let columns = Columns::of_table(&visible(table));
    let types = columns.iter().map(|column| to_substrait(&column.data_type)).collect();
    let names = columns.iter().map(|column| column.name.clone()).collect();
    let nullability = Nullability::Required as i32;
    read.base_schema = Some(NamedStruct { names, r#struct: Some(Struct { types, nullability, ..Struct::default() }) });
}

/// Whether it is `INSERT INTO <table> DEFAULT VALUES` and says nothing else.
fn is_of_defaults(statement: &Statement) -> bool {
    let Statement::Statement(statement) = statement else { return false };
    match &**statement {
        ast::Statement::Insert(insert) => insert.to_string() == format!("INSERT INTO {} DEFAULT VALUES", insert.table),
        _ => false,
    }
}

/// The table `named` is, and an INSERT into it that sets no column.
fn write_of<'a>(tables: &'a [Table], default: &str, named: &TableReference) -> Result<(&'a Table, Write), LinkError> {
    let whole = named.clone().resolve(default, SCHEMA);
    let (catalog, schema, name) = (&*whole.catalog, &*whole.schema, &*whole.table);
    let table = found(tables, &[], (catalog, schema, name), named)?;
    let write = Write {
        catalog: Some(catalog.to_owned()),
        schema: schema.to_owned(),
        table: name.to_owned(),
        verb: Verb::Insert,
        merge: false,
        on_conflict: 0,
        target_columns: Vec::new(),
        source_width: 0,
        condition: None,
        set_columns: Vec::new(),
        values: Vec::new(),
        returning: Vec::new(),
        returning_types: Vec::new(),
        actions: Vec::new(),
    };
    Ok((table, write))
}

fn write(state: &SessionState, tables: &[Table], default: &str, dml: DmlStatement) -> Result<Change, LinkError> {
    let (table, mut write) = write_of(tables, default, &dml.table_name)?;
    let input = Arc::unwrap_or_clone(dml.input);
    let mut producer = DefaultSubstraitProducer::new(state);
    let mut source = None;
    match dml.op {
        WriteOp::Insert(InsertOp::Append) => {
            let (columns, rows) = inserted(input, table)?;
            let mut plan = substrait(state, tables, default, &rows, &Hidden::default())?;
            let Some(plan_rel::RelType::Root(root)) = plan.relations.pop().and_then(|of| of.rel_type) else {
                return Err(LinkError::invalid_input("an INSERT's rows are no plan"));
            };
            let rel: Rel = root.input.ok_or_else(|| LinkError::invalid_input("an INSERT's rows are no plan"))?;
            write.source_width = columns.len();
            write.set_columns = columns;
            source = Some((Source::Plan(Box::new(rel)), plan.extensions));
        }
        WriteOp::Update => {
            let LogicalPlan::Projection(Projection { expr: values, input, .. }) = input else {
                return Err(LinkError::not_implemented("n6k-fusion does not serve this UPDATE"));
            };
            let over = Arc::clone(input.schema());
            let condition = condition_of(Arc::unwrap_or_clone(input), &dml.table_name)?;
            write.verb = Verb::Update;
            write.target_columns = names_of(table);
            for (value, column) in values.into_iter().zip(names_of(table)) {
                let value = value.unalias();
                if !matches!(&value, Expr::Column(of) if of.name == column) {
                    write.values.push(rex(&mut producer, &value, &over)?);
                    write.set_columns.push(column);
                }
            }
            if write.set_columns.is_empty() {
                return Err(LinkError::invalid_input("an UPDATE sets no column"));
            }
            write.condition = condition.map(|(of, over)| rex(&mut producer, &of, &over)).transpose()?;
        }
        WriteOp::Delete => {
            write.verb = Verb::Delete;
            write.target_columns = names_of(table);
            let condition = condition_of(input, &dml.table_name)?;
            write.condition = condition.map(|(of, over)| rex(&mut producer, &of, &over)).transpose()?;
        }
        op => return Err(LinkError::not_implemented(format!("n6k-fusion does not serve {}", op.name()))),
    }
    let (source, declared): (Option<Source>, Vec<Declared>) = match source {
        Some((source, declared)) => (Some(source), declared),
        None => (None, producer.get_extensions().into()),
    };
    Ok(Change { write, declared, source, continues: false, more: false })
}

fn rex(
    producer: &mut DefaultSubstraitProducer,
    expr: &Expr,
    over: &DFSchemaRef,
) -> Result<proto::Expression, LinkError> {
    to_substrait_rex(producer, expr, over).map_err(failed)
}

/// The condition of an UPDATE's or a DELETE's rows, and what it is over: a scan of the table it writes and nothing else.
fn condition_of(input: LogicalPlan, written: &TableReference) -> Result<Option<(Expr, DFSchemaRef)>, LinkError> {
    let (condition, scanned) = match input {
        LogicalPlan::Filter(filter) => {
            let over = Arc::clone(filter.input.schema());
            (Some((filter.predicate, over)), Arc::unwrap_or_clone(filter.input))
        }
        other => (None, other),
    };
    let mut scanned = &scanned;
    loop {
        scanned = match scanned {
            LogicalPlan::SubqueryAlias(alias) => &alias.input,
            LogicalPlan::Projection(projection) if projection.expr.iter().all(|e| matches!(e, Expr::Column(_))) => {
                &projection.input
            }
            LogicalPlan::TableScan(scan) if scan.table_name == *written => {
                if let Some((condition, _)) = &condition {
                    let reads_more = condition
                        .exists(|e| Ok(matches!(e, Expr::ScalarSubquery(_) | Expr::InSubquery(_) | Expr::Exists(_))))
                        .map_err(failed)?;
                    if reads_more {
                        return Err(LinkError::not_implemented(
                            "n6k-fusion does not serve a subquery in an UPDATE or DELETE",
                        ));
                    }
                }
                return Ok(condition);
            }
            _ => {
                return Err(LinkError::not_implemented(
                    "n6k-fusion serves an UPDATE or DELETE of one table and no other",
                ));
            }
        };
    }
}

/// The columns an INSERT sets, and its rows: DataFusion's fill those it does not set with their default.
fn inserted(input: LogicalPlan, table: &Table) -> Result<(Vec<String>, LogicalPlan), LinkError> {
    let LogicalPlan::Projection(Projection { expr: values, input, .. }) = input else {
        return Err(LinkError::not_implemented("n6k-fusion does not serve this INSERT"));
    };
    let mut columns = Vec::new();
    let mut set = Vec::new();
    for (value, column) in values.into_iter().zip(names_of(table)) {
        let value = value.unalias();
        let mut given = &value;
        while let Expr::Cast(cast) = given {
            given = &cast.expr;
        }
        if matches!(given, Expr::Column(_)) {
            set.push(value.alias(format!("c{}", columns.len())));
            columns.push(column);
        }
    }
    Ok((columns, LogicalPlan::Projection(Projection::try_new(set, input).map_err(failed)?)))
}

/// The columns of `table` but its row id.
pub fn visible(table: &Table) -> SchemaRef {
    let fields = table.columns.fields().iter().filter(|f| f.name() != ROW_ID).cloned();
    Arc::new(Schema::new(fields.collect::<Vec<_>>()))
}

fn names_of(table: &Table) -> Vec<String> {
    visible(table).fields().iter().map(|field| field.name().clone()).collect()
}
