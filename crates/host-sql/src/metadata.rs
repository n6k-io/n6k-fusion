//! What a statement asks of the tables themselves, or of SQL, answered as DuckDB and its n6k extension answer it: its
//! rows are lent to the statement, which reads them as any others.

use std::ops::ControlFlow;
use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, BooleanArray, Int64Array, ListBuilder, MapBuilder, RecordBatch, StringArray, StringBuilder,
    StructArray,
};
use datafusion::arrow::array::{ListArray, new_null_array};
use datafusion::arrow::buffer::OffsetBuffer;
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::TableReference;
use datafusion::common::config::Dialect;
use datafusion::sql::parser::Statement;
use datafusion::sql::sqlparser::ast::{
    self, DescribeAlias, Expr, Function, FunctionArg, FunctionArgExpr, FunctionArguments, Ident, ObjectName, Select,
    SelectItem, TableAlias, TableFactor, Value, VisitMut, VisitorMut,
};
use n6k_fusion_common::memory::RowReservation;
use n6k_fusion_common::types::{Columns, Type, UNSUPPORTED_NAME};
use n6k_fusion_common::wire::types::to_client;
use n6k_fusion_core::{Core, Lent};
use n6k_fusion_crossing::error::LinkError;
use n6k_fusion_protocol::provider::Table;

use crate::plan::{SCHEMA, found, statements, visible};
use crate::text;

/// What a client may be told of.
pub struct Shown<'a> {
    pub core: &'a Core,
    pub tables: &'a [Table],
    /// The catalogs that cannot be used, and why.
    pub gone: &'a [(String, String)],
    /// The catalog of a name without one.
    pub default: Option<&'a str>,
}

impl Shown<'_> {
    pub fn has_catalog(&self, name: &str) -> bool {
        self.default == Some(name)
            || self.tables.iter().any(|table| table.catalog.as_deref() == Some(name))
            || self.gone.iter().any(|(gone, _)| gone == name)
    }

    fn table(&self, name: &ObjectName) -> Result<&Table, LinkError> {
        let parts = parts(name);
        let of = match &parts[..] {
            [name] => TableReference::bare(name.as_str()),
            [schema, name] => TableReference::partial(schema.as_str(), name.as_str()),
            [catalog, schema, name] => TableReference::full(catalog.as_str(), schema.as_str(), name.as_str()),
            _ => return Err(LinkError::refused(format!("the table {name}"))),
        };
        let whole = of.clone().resolve(self.default.unwrap_or_default(), SCHEMA);
        found(self.tables, self.gone, (&whole.catalog, &whole.schema, &whole.table), &of)
    }

    fn lend(&self, batch: &RecordBatch) -> Result<Lent, LinkError> {
        let columns = Columns::of_table(batch.schema_ref());
        let batch = columns.fit(batch).map_err(wrong)?;
        let kept = RowReservation::of([&batch])?;
        let lent = self.core.lend(columns);
        lent.fill(vec![batch], vec![kept]);
        Ok(lent)
    }
}

/// Has `statement` read the metadata it names from what this gives.
pub fn rewrite(statement: &mut Statement, shown: &Shown) -> Result<Vec<Lent>, LinkError> {
    let Statement::Statement(inner) = &mut *statement else { return Ok(Vec::new()) };
    match &**inner {
        ast::Statement::ExplainTable {
            describe_alias: DescribeAlias::Describe | DescribeAlias::Desc,
            table_name,
            ..
        } => {
            let lent = shown.lend(&described(shown.table(table_name)?)?)?;
            *statement = statements(&format!("SELECT * FROM {}", name_of(&lent)), Dialect::Generic)?.remove(0);
            Ok(vec![lent])
        }
        ast::Statement::Explain { describe_alias: DescribeAlias::Describe | DescribeAlias::Desc, .. } => {
            Err(LinkError::not_implemented("n6k-fusion does not serve DESCRIBE of a query"))
        }
        _ => {
            let mut rewriter = Rewriter { shown, lent: Vec::new(), listed: None };
            match inner.visit(&mut rewriter) {
                ControlFlow::Break(error) => Err(error),
                ControlFlow::Continue(()) => Ok(rewriter.lent),
            }
        }
    }
}

struct Rewriter<'a> {
    shown: &'a Shown<'a>,
    lent: Vec<Lent>,
    /// `information_schema.tables`, once it is lent.
    listed: Option<ObjectName>,
}

impl VisitorMut for Rewriter<'_> {
    type Break = LinkError;

    fn pre_visit_table_factor(&mut self, factor: &mut TableFactor) -> ControlFlow<LinkError> {
        match self.lent_for(factor) {
            Ok(()) => ControlFlow::Continue(()),
            Err(error) => ControlFlow::Break(error),
        }
    }

    fn pre_visit_select(&mut self, select: &mut Select) -> ControlFlow<LinkError> {
        for item in &mut select.projection {
            if let SelectItem::UnnamedExpr(Expr::Function(function)) = item
                && let Some(name) = constant(function)
            {
                let alias = Ident::with_quote('"', format!("{name}()"));
                *item = SelectItem::ExprWithAlias { expr: Expr::Function(function.clone()), alias };
            }
        }
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<LinkError> {
        let Expr::Function(function) = expr else { return ControlFlow::Continue(()) };
        let value = match (constant(function), self.shown.default) {
            (None, _) => return ControlFlow::Continue(()),
            (Some("version"), _) => concat!("n6k-fusion ", env!("CARGO_PKG_VERSION")),
            (Some("current_schema"), _) => SCHEMA,
            (_, Some(catalog)) => catalog,
            _ => return ControlFlow::Break(wrong("current_database(): no catalog is the current one")),
        };
        *expr = Expr::Value(Value::SingleQuotedString(value.to_owned()).with_empty_span());
        ControlFlow::Continue(())
    }
}

/// The name of the constant `function` is, if it is one.
fn constant(function: &Function) -> Option<&'static str> {
    let FunctionArguments::List(given) = &function.args else { return None };
    if !given.args.is_empty() || function.over.is_some() || function.filter.is_some() {
        return None;
    }
    let [name] = &parts(&function.name)[..] else { return None };
    ["version", "current_database", "current_schema"].into_iter().find(|constant| name == constant)
}

impl Rewriter<'_> {
    fn lent_for(&mut self, factor: &mut TableFactor) -> Result<(), LinkError> {
        let TableFactor::Table { name, alias, args, .. } = factor else { return Ok(()) };
        let called = match args.take() {
            Some(args) => {
                let lent = self.shown.lend(&answered(name, args.args, self.shown)?)?;
                let called = name_of(&lent);
                self.lent.push(lent);
                called
            }
            None if self.lists_tables(name) => match &self.listed {
                Some(listed) => listed.clone(),
                None => {
                    let lent = self.shown.lend(&listed(self.shown.tables)?)?;
                    let called = name_of(&lent);
                    self.lent.push(lent);
                    self.listed.insert(called).clone()
                }
            },
            None => return Ok(()),
        };
        let own = std::mem::replace(name, called);
        if alias.is_none() {
            let name = own.0.last().and_then(|part| part.as_ident()).cloned().unwrap_or_else(|| Ident::new("rows"));
            *alias = Some(TableAlias { explicit: true, name, columns: Vec::new(), at: None });
        }
        Ok(())
    }

    /// Unless a table of that name is served.
    fn lists_tables(&self, name: &ObjectName) -> bool {
        let parts = parts(name);
        let shown = match &parts[..] {
            [schema, table] => schema == "information_schema" && table == "tables",
            [catalog, schema, table] => {
                schema == "information_schema" && table == "tables" && self.shown.has_catalog(catalog)
            }
            _ => false,
        };
        shown && self.shown.table(name).is_err()
    }
}

/// Each as it is compared: in lower case, but for one in quotes.
fn parts(name: &ObjectName) -> Vec<String> {
    let part = |ident: &Ident| match ident.quote_style {
        Some(_) => ident.value.clone(),
        None => ident.value.to_ascii_lowercase(),
    };
    name.0.iter().map(|of| of.as_ident().map(part).unwrap_or_default()).collect()
}

fn name_of(lent: &Lent) -> ObjectName {
    let Table { catalog, schema, name, .. } = lent.table();
    let parts = [catalog.unwrap_or_default(), schema, name];
    ObjectName::from(parts.map(|part| Ident::with_quote('"', part)).to_vec())
}

pub fn wrong(error: impl ToString) -> LinkError {
    LinkError::invalid_input(error.to_string())
}

/// The rows of the table function `name`.
fn answered(name: &ObjectName, args: Vec<FunctionArg>, shown: &Shown) -> Result<RecordBatch, LinkError> {
    let parts = parts(name);
    let [function] = &parts[..] else { return Err(LinkError::refused(format!("the function {name}"))) };
    match function.as_str() {
        "n6k_table_describe" => {
            let [catalog, schema, table] = texts_of(function, args, ["", "schema", "table"])?;
            let (Some(catalog), Some(table)) = (catalog, table) else {
                return Err(wrong("n6k_table_describe needs a catalog and a \"table\""));
            };
            let schema = schema.as_deref().unwrap_or(SCHEMA);
            let named = TableReference::full(catalog.as_str(), schema, table.as_str());
            described_whole(found(shown.tables, shown.gone, (&catalog, schema, &table), &named)?)
        }
        "n6k_split_statements" => {
            let split = text::split(&the_text(function, args)?)?;
            let ordinality: Int64Array = (1..).take(split.len()).collect::<Vec<i64>>().into();
            batch(vec![
                ("ordinality", Arc::new(ordinality)),
                ("statement", texts(split.iter().map(|(statement, _)| Some(statement.as_str())))),
                ("statement_type", texts(split.iter().map(|(_, of)| Some(of.as_str())))),
            ])
        }
        "n6k_parse_sql_get_tables" => {
            let named = text::tables(&the_text(function, args)?, shown)?;
            batch(vec![
                ("catalog", texts(named.iter().map(|of| of.catalog.as_deref()))),
                ("schema", texts(named.iter().map(|of| of.schema.as_deref()))),
                ("table_name", texts(named.iter().map(|of| Some(of.name.as_str())))),
                ("ref_type", texts(named.iter().map(|of| Some(of.kind)))),
                ("privilege_type", texts(named.iter().map(|of| Some(of.privilege)))),
            ])
        }
        _ => Err(LinkError::refused(format!("the function {name}"))),
    }
}

fn the_text(function: &str, args: Vec<FunctionArg>) -> Result<String, LinkError> {
    let [text] = texts_of(function, args, [""])?;
    text.ok_or_else(|| wrong(format!("{function} needs a text")))
}

/// The arguments of `function`, by name: the one without a name is `""`.
fn texts_of<const N: usize>(
    function: &str,
    args: Vec<FunctionArg>,
    names: [&str; N],
) -> Result<[Option<String>; N], LinkError> {
    let mut given = [const { None }; N];
    for arg in args {
        let (name, value) = match arg {
            FunctionArg::Unnamed(value) => (String::new(), value),
            FunctionArg::Named { name, arg, .. } => (name.value.to_ascii_lowercase(), arg),
            FunctionArg::ExprNamed { name, .. } => (name.to_string(), FunctionArgExpr::Wildcard),
        };
        let at = names.iter().position(|of| *of == name).filter(|at| given[*at].is_none());
        let at = at.ok_or_else(|| wrong(format!("{function} does not take this argument: {name}")))?;
        let text = match value {
            FunctionArgExpr::Expr(Expr::Value(value)) => value.value.into_string(),
            _ => None,
        };
        given[at] = Some(text.ok_or_else(|| wrong(format!("{function} takes only constant text")))?);
    }
    Ok(given)
}

fn texts<'a>(of: impl Iterator<Item = Option<&'a str>>) -> ArrayRef {
    Arc::new(of.collect::<StringArray>())
}

fn batch(columns: Vec<(&str, ArrayRef)>) -> Result<RecordBatch, LinkError> {
    RecordBatch::try_from_iter_with_nullable(columns.into_iter().map(|(name, values)| (name, values, true)))
        .map_err(wrong)
}

/// `information_schema.tables`
fn listed(tables: &[Table]) -> Result<RecordBatch, LinkError> {
    let all = |text| texts(tables.iter().map(|_| text));
    let writable = |table: &Table| if table.verbs.iter().any(|verb| verb == "insert") { "YES" } else { "NO" };
    batch(vec![
        ("table_catalog", texts(tables.iter().map(|table| table.catalog.as_deref()))),
        ("table_schema", texts(tables.iter().map(|table| Some(table.schema.as_str())))),
        ("table_name", texts(tables.iter().map(|table| Some(table.name.as_str())))),
        ("table_type", all(Some("BASE TABLE"))),
        ("self_referencing_column_name", all(None)),
        ("reference_generation", all(None)),
        ("user_defined_type_catalog", all(None)),
        ("user_defined_type_schema", all(None)),
        ("user_defined_type_name", all(None)),
        ("is_insertable_into", texts(tables.iter().map(|table| Some(writable(table))))),
        ("is_typed", all(Some("NO"))),
        ("commit_action", all(None)),
        ("TABLE_COMMENT", all(None)),
    ])
}

struct Described {
    name: String,
    of: String,
    nullable: bool,
    labels: Vec<String>,
}

fn columns_of(table: &Table) -> Vec<Described> {
    let schema = visible(table);
    let columns = Columns::try_from(schema.as_ref()).unwrap_or_else(|_| Columns::of_table(&schema));
    let described = columns.iter().map(|column| Described {
        name: column.name.clone(),
        of: match &column.unsupported {
            Some(_) => UNSUPPORTED_NAME.to_owned(),
            None => to_client(&column.data_type).as_ref().unwrap_or(&column.data_type).to_string(),
        },
        nullable: column.nullable && !table.primary_keys.contains(&column.name),
        labels: match &column.data_type {
            Type::Enum(labels) => labels.iter().cloned().collect(),
            _ => Vec::new(),
        },
    });
    described.collect()
}

/// `DESCRIBE`
fn described(table: &Table) -> Result<RecordBatch, LinkError> {
    let columns = columns_of(table);
    let key = |column: &Described| match () {
        () if table.primary_keys.contains(&column.name) => Some("PRI"),
        () if table.unique_keys.iter().flatten().any(|name| *name == column.name) => Some("UNI"),
        () => None,
    };
    batch(vec![
        ("column_name", texts(columns.iter().map(|column| Some(column.name.as_str())))),
        ("column_type", texts(columns.iter().map(|column| Some(column.of.as_str())))),
        ("null", texts(columns.iter().map(|column| Some(if column.nullable { "YES" } else { "NO" })))),
        ("key", texts(columns.iter().map(key))),
        ("default", texts(columns.iter().map(|_| None))),
        ("extra", texts(columns.iter().map(|_| None))),
    ])
}

/// `n6k_table_describe`
fn described_whole(table: &Table) -> Result<RecordBatch, LinkError> {
    let columns = columns_of(table);
    let fields: Vec<(&str, ArrayRef)> = vec![
        ("name", texts(columns.iter().map(|column| Some(column.name.as_str())))),
        ("type", texts(columns.iter().map(|column| Some(column.of.as_str())))),
        ("nullable", Arc::new(columns.iter().map(|column| Some(column.nullable)).collect::<BooleanArray>())),
        ("default", new_null_array(&DataType::Utf8, columns.len())),
    ];
    let fields =
        fields.into_iter().map(|(name, values)| (Arc::new(Field::new(name, values.data_type().clone(), true)), values));
    let each = StructArray::from(fields.collect::<Vec<_>>());
    let item = Arc::new(Field::new("item", each.data_type().clone(), true));
    let whole = ListArray::new(item, OffsetBuffer::from_lengths([columns.len()]), Arc::new(each), None);

    let list = |of: &[String]| {
        let mut list = ListBuilder::new(StringBuilder::new());
        list.append_value(of.iter().map(Some));
        Arc::new(list.finish()) as ArrayRef
    };
    let mut enums = MapBuilder::new(None, StringBuilder::new(), ListBuilder::new(StringBuilder::new()));
    for column in columns.iter().filter(|column| !column.labels.is_empty()) {
        enums.keys().append_value(&column.name);
        enums.values().append_value(column.labels.iter().map(Some));
    }
    enums.append(true).map_err(wrong)?;
    batch(vec![
        ("columns", Arc::new(whole)),
        ("primary_key", list(&table.primary_keys)),
        ("verbs", list(&table.verbs)),
        ("enums", Arc::new(enums.finish())),
    ])
}
