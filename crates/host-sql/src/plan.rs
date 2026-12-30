//! The host's SQL, planned by DataFusion over the tables a `Core` serves, and written as the Substrait a client sends.

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::memory::{MemoryCatalogProvider, MemorySchemaProvider};
use datafusion::catalog::{CatalogProvider, TableProvider};
use datafusion::common::config::Dialect;
use datafusion::common::tree_node::TreeNode;
use datafusion::common::{DFSchemaRef, TableReference};
use datafusion::datasource::empty::EmptyTable;
use datafusion::execution::{SessionState, SessionStateBuilder};
use datafusion::logical_expr::dml::InsertOp;
use datafusion::logical_expr::{DmlStatement, Expr, LogicalPlan, Projection, WriteOp};
use datafusion::prelude::SessionContext;
use datafusion::sql::parser::Statement;
use datafusion::sql::sqlparser::ast;
use datafusion_substrait::logical_plan::producer::{SubstraitProducer, to_substrait_rex};
use n6k_fusion_common::types::{Columns, to_substrait};
use n6k_fusion_core::Lent;
use n6k_fusion_protocol::extension::Verb;
use n6k_fusion_protocol::plan;
use n6k_fusion_protocol::provider::{Change, Declared, Source, Table, Write};
use n6k_fusion_protocol::substrait::proto::r#type::{Nullability, Struct};
use n6k_fusion_protocol::substrait::proto::{self, NamedStruct, ReadRel, Rel, plan_rel};
use n6k_fusion_serving::error::LinkError;
use n6k_fusion_serving::sql::Planned;

use crate::error::failed;
use crate::names::{Hidden, Told};
use crate::tables::{SCHEMA, Tables, visible};
use crate::writer::Writer;
use crate::{arithmetic, functions, joins, metadata, names, unnested, using, writer};

/// How a dialect has a statement planned.
pub struct Rules {
    pub parser: Dialect,
    /// Where an ORDER BY does not say.
    pub nulls_last: bool,
    pub unserved: joins::Unserved,
}

/// The tables a statement names, for DataFusion to plan it over.
pub struct Found<'a> {
    over: Tables<'a>,
    lent: Vec<Lent>,
    state: SessionState,
    references: Vec<TableReference>,
    /// As `catalog.schema.name`.
    named: Vec<String>,
    /// Of each table.
    columns: Vec<SchemaRef>,
}

/// Has `statement` say its joins and its metadata as DataFusion reads them, and finds its tables among `over`.
pub fn find<'a>(statement: &mut Statement, mut over: Tables<'a>, rules: &Rules) -> Result<Found<'a>, LinkError> {
    joins::rewrite(statement, rules.unserved)?;
    unnested::rewrite(statement)?;
    let lent = metadata::rewrite(statement, &over)?;
    over.all.extend(lent.iter().map(Lent::table));
    let default = over.default.unwrap_or_default();
    let writing = SessionStateBuilder::new().with_default_features();
    let context = SessionContext::new_with_state(writing.build());
    let mut state = context.state();
    functions::register(&mut state).map_err(failed)?;
    names::register(&mut state).map_err(failed)?;
    let options = state.config_mut().options_mut();
    options.catalog.default_catalog = default.to_owned();
    options.catalog.default_schema = SCHEMA.to_owned();
    options.sql_parser.dialect = rules.parser;
    if rules.nulls_last {
        options.sql_parser.default_null_ordering = "nulls_last".to_owned();
    }
    options.sql_parser.enable_subquery_sort_elimination = false;
    state.register_relation_planner(Arc::new(joins::Marked)).map_err(failed)?;
    let mut named = Vec::new();
    let mut catalogs: HashMap<String, Arc<MemoryCatalogProvider>> = HashMap::new();
    let references = state.resolve_table_references(statement).map_err(failed)?;
    let mut columns = Vec::new();
    for reference in &references {
        let resolved = reference.clone().resolve(default, SCHEMA);
        let (catalog, schema, name) = (&*resolved.catalog, &*resolved.schema, &*resolved.table);
        let table = over.found((catalog, schema, name), reference)?;
        columns.push(visible(table));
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
    Ok(Found { over, lent, state, references, named, columns })
}

impl Found<'_> {
    pub fn columns(&self) -> impl Iterator<Item = &str> {
        self.columns.iter().flat_map(|columns| columns.fields()).map(|field| field.name().as_str())
    }

    /// Also the tables it names, as `catalog.schema.name`.
    pub async fn plan(self, mut statement: Statement) -> Result<(Planned, Vec<String>), LinkError> {
        if let ([written], true) = (&self.references[..], is_of_defaults(&statement)) {
            let write = write_of(&self.over, written)?.1;
            let change = Change { write, declared: Vec::new(), source: None, continues: false, more: false };
            return Ok((Planned::Write(Box::new(change)), self.named));
        }
        let Self { over, lent, state, named, .. } = self;
        names::tell_casts(&mut statement);
        using::rewrite(&mut statement, &state)?;
        let hidden = names::hide(&mut statement);
        let planned = state.statement_to_plan(statement).await.map_err(failed)?;
        let (planned, told) = names::with_casts(planned).map_err(failed)?;
        let planned = arithmetic::divided(planned).map_err(failed)?;
        let planned = state.analyzer().execute_and_check(planned, state.config_options(), |_, _| {}).map_err(failed)?;
        let planned = writer::with_windows_unfiltered(planned).map_err(failed)?;
        let planned = writer::with_typed_nulls(planned).map_err(failed)?;
        let planned = match planned {
            LogicalPlan::Dml(dml) => Planned::Write(Box::new(write(&state, &over, dml)?)),
            LogicalPlan::Ddl(_)
            | LogicalPlan::Statement(_)
            | LogicalPlan::Explain(_)
            | LogicalPlan::Analyze(_)
            | LogicalPlan::Copy(_) => {
                return Err(LinkError::not_implemented("n6k-fusion serves SELECT, INSERT, UPDATE and DELETE"));
            }
            read => Planned::Read(Box::new(substrait(&state, &over, &read, (&told, &hidden))?), lent),
        };
        Ok((planned, named))
    }
}

/// `read` as Substrait, whose tables are named in full and read as the types they are served as.
fn substrait(
    state: &SessionState,
    over: &Tables<'_>,
    read: &LogicalPlan,
    (told, hidden): (&Told, &Hidden),
) -> Result<proto::Plan, LinkError> {
    let names = read.schema().fields().iter().map(|field| field.name().clone()).collect();
    let names = hidden.restore(told.untold(names));
    let mut plan =
        writer::plan(arithmetic::with_series(read.clone()).map_err(failed)?, state, names).map_err(failed)?;
    plan::walk(&mut plan, |read| served_as(read, over))?;
    Ok(plan)
}

fn served_as(read: &mut ReadRel, over: &Tables<'_>) {
    let Some(proto::read_rel::ReadType::NamedTable(named)) = &mut read.read_type else { return };
    match named.names.len() {
        1 => drop(named.names.splice(0..0, [over.default.unwrap_or_default().to_owned(), SCHEMA.to_owned()])),
        2 => named.names.insert(0, over.default.unwrap_or_default().to_owned()),
        _ => {}
    }
    let [catalog, schema, name] = &named.names[..] else { return };
    let found = over
        .all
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
fn write_of<'a>(over: &'a Tables<'_>, named: &TableReference) -> Result<(&'a Table, Write), LinkError> {
    let whole = named.clone().resolve(over.default.unwrap_or_default(), SCHEMA);
    let (catalog, schema, name) = (&*whole.catalog, &*whole.schema, &*whole.table);
    let table = over.found((catalog, schema, name), named)?;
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

fn write(state: &SessionState, over: &Tables<'_>, dml: DmlStatement) -> Result<Change, LinkError> {
    let (table, mut write) = write_of(over, &dml.table_name)?;
    let input = Arc::unwrap_or_clone(dml.input);
    let mut producer = Writer::new(state);
    let mut source = None;
    match dml.op {
        WriteOp::Insert(InsertOp::Append) => {
            let (columns, rows) = inserted(input, table)?;
            let mut plan = substrait(state, over, &rows, (&Told::default(), &Hidden::default()))?;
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

fn rex(producer: &mut Writer<'_>, expr: &Expr, over: &DFSchemaRef) -> Result<proto::Expression, LinkError> {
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

fn names_of(table: &Table) -> Vec<String> {
    visible(table).fields().iter().map(|field| field.name().clone()).collect()
}
