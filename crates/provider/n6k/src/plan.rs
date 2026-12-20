//! Writes DataFusion's plans as the n6k client writes its own: Substrait, as JSON, every column by its place. What is
//! not known to mean the same on every remote is refused, and runs here instead. A remote may not say that it does not
//! know a field: n6k's own server reads past a filter in a `read`.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::metadata::FieldMetadata;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{Column, DFSchema, JoinType, NullEquality, ScalarValue};
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::expr::{AggregateFunction, InList, NullTreatment, WindowFunctionDefinition};
use datafusion::logical_expr::{
    BinaryExpr, Distinct, Expr, ExprSchemable, FetchType, Join, LogicalPlan, Operator, SkipType, SortExpr, TableScan,
    WindowFrameBound, WindowFrameUnits,
};
use n6k_fusion_core::split;
use n6k_fusion_core::types::{Column as ServedColumn, Columns, Float, Int, Type, cast_call};
use n6k_fusion_core::unsupported;
use n6k_fusion_core::write::ROW_ID;
use n6k_fusion_core::write::typed;
use n6k_fusion_crossing::connection::COMPAT_ESCAPE;
use n6k_fusion_crossing::types::{cast, constant, said};
use n6k_fusion_executor_datafusion::functions::undeclared;
use n6k_fusion_protocol::extension::{self, Relation as _, Seam, Slice};
use serde_json::{Value as Json, json};

use crate::types::{self, nullable, substrait};

/// The calls a remote has, as `(name, argument types)`. Names are in DuckDB's spelling.
pub type Calls = HashSet<(String, Vec<Type>)>;

/// The columns of a remote's tables, by `(schema, table)`.
pub type Tables = HashMap<(String, String), Vec<types::Column>>;

/// How deep a plan may be: a remote reads no more than 128.
const DEEPEST: usize = 110;

fn unsupported<T>(what: impl std::fmt::Display) -> Result<T> {
    Err(DataFusionError::NotImplemented(format!("{what} on a remote n6k server")))
}

/// As they are served.
pub fn served(columns: &[types::Column]) -> Columns {
    let column = |c: &types::Column| match &c.unsupported {
        Some(named) => ServedColumn::read_at_source(&c.name, named, true),
        None => ServedColumn::new(&c.name, c.data_type.clone(), true),
    };
    Columns::new(columns.iter().map(column).collect())
}

#[derive(Debug)]
pub struct Relation {
    pub json: Json,
    /// How many columns it has: those of its plan come first.
    pub width: usize,
}

/// A write, as it is written.
pub type Write = extension::Write<Json, Json>;

/// What one slice of a statement does, and how many columns it answers with.
pub struct Root {
    pub does: Operation,
    pub width: usize,
}

pub enum Operation {
    Read(Json),
    Write(Box<Write>, Source),
}

/// Where a write has its rows from.
pub enum Source {
    Nowhere,
    Relation(Json),
    /// They are sent, and are of these types.
    Sent(Vec<Json>),
}

/// Slices, and the functions they call.
pub struct Statement {
    functions: Vec<String>,
    roots: Vec<Root>,
}

impl Root {
    fn json(&self, id: i64) -> Json {
        let input = match &self.does {
            Operation::Read(read) => read.clone(),
            Operation::Write(write, Source::Nowhere) => write.leaf(),
            Operation::Write(write, Source::Relation(source)) => write.over(source.clone()),
            Operation::Write(write, Source::Sent(types)) => {
                write.over(Seam { id, ordered: true, types: types.clone() }.leaf())
            }
        };
        let names: Vec<String> = (0..self.width).map(|i| format!("c{i}")).collect();
        json!({ "root": { "input": Slice { id, ordered: true }.over(input), "names": names } })
    }
}

impl Statement {
    pub fn slices(&self) -> usize {
        self.roots.len()
    }

    /// Its plan, whose slices are numbered from `first`.
    pub fn plan(&self, first: i64) -> Json {
        let declared = self.functions.iter().zip(1..).map(|(name, anchor)| {
            json!({ "extensionFunction": { "extensionUriReference": 1, "functionAnchor": anchor, "name": name } })
        });
        json!({
            "version": { "minorNumber": 98, "producer": "n6k-fusion" },
            "extensionUris": [{ "extensionUriAnchor": 1, "uri": "https://github.com/substrait-io/substrait" }],
            "extensions": declared.collect::<Vec<_>>(),
            "relations": self.roots.iter().zip(first..).map(|(root, id)| root.json(id)).collect::<Vec<_>>(),
        })
    }
}

pub fn field(i: usize) -> Json {
    json!({ "selection": { "directReference": { "structField": { "field": i } }, "rootReference": {} } })
}

/// The column at `i` as it is served: through its cast, if it has one.
pub fn field_as(i: usize, column: Option<&types::Column>) -> Json {
    match column {
        Some(column) if column.cast => cast(field(i), &said(&column.data_type)),
        _ => field(i),
    }
}

fn project(input: Relation, mut expressions: Vec<Json>) -> Relation {
    if expressions.is_empty() {
        // There are still rows to count.
        expressions.push(field(0));
    }
    let width = expressions.len();
    let places: Vec<usize> = (input.width..input.width + width).collect();
    let json = json!({ "project": {
        "common": { "emit": { "outputMapping": places } }, "input": input.json, "expressions": expressions
    } });
    Relation { json, width }
}

fn filter(input: Relation, condition: Json) -> Relation {
    Relation { json: json!({ "filter": { "input": input.json, "condition": condition } }), width: input.width }
}

fn limit(input: Relation, skip: usize, fetch: Option<usize>) -> Relation {
    let count = fetch.map_or(-1, |fetch| i64::try_from(fetch).unwrap_or(i64::MAX));
    let json = json!({ "fetch": { "input": input.json, "offset": skip.to_string(), "count": count.to_string() } });
    Relation { json, width: input.width }
}

fn depth(node: &Json) -> usize {
    1 + match node {
        Json::Object(map) => map.values().map(depth).max().unwrap_or(0),
        Json::Array(items) => items.iter().map(depth).max().unwrap_or(0),
        _ => 0,
    }
}

type Places<'a> = dyn Fn(&Column) -> Result<Json> + 'a;

/// Where an expression finds its columns.
pub struct Scope<'a> {
    /// What a column is in the plan, where that is not its place in `schema`.
    pub place: Option<&'a Places<'a>>,
    pub schema: &'a DFSchema,
}

pub struct Writer<'a> {
    pub tables: &'a Tables,
    pub calls: &'a Calls,
    /// Whether the remote reads a LIKE's `compat_escape`.
    escapes: bool,
    /// Whether the remote reads `crossing.Granted`.
    granted: bool,
    /// A grant's filter is sent as a plain filter: the remote may run what is over it on a row it drops.
    pub unfenced: bool,
    /// Those the plan calls: each is declared, and then called by its number.
    functions: Vec<String>,
}

impl<'a> Writer<'a> {
    pub fn new(tables: &'a Tables, calls: &'a Calls, escapes: bool, granted: bool) -> Self {
        Self { tables, calls, escapes, granted, unfenced: false, functions: Vec::new() }
    }

    fn table(&self, scan: &TableScan) -> Result<&'a [types::Column]> {
        let name = (scan.table_name.schema().unwrap_or("main").to_owned(), scan.table_name.table().to_owned());
        let table = self.tables.get(&name).map(Vec::as_slice);
        table.ok_or_else(|| DataFusionError::Plan(format!("the remote has no table {}", scan.table_name)))
    }

    pub fn statement(self, roots: Vec<Root>) -> Result<Statement> {
        let statement = Statement { functions: self.functions, roots };
        if depth(&statement.plan(0)) > DEEPEST { unsupported("so deep a plan") } else { Ok(statement) }
    }

    fn declare_function(&mut self, name: &str) -> usize {
        let known = self.functions.iter().position(|n| n == name);
        1 + known.unwrap_or_else(|| {
            self.functions.push(name.to_owned());
            self.functions.len() - 1
        })
    }

    pub fn call(&mut self, name: &str, returns: &Field, arguments: Vec<Json>) -> Result<Json> {
        let arguments: Vec<Json> = arguments.into_iter().map(|a| json!({ "value": a })).collect();
        let reference = self.declare_function(name);
        Ok(json!({ "scalarFunction": {
            "functionReference": reference, "outputType": type_of(returns)?, "arguments": arguments
        } }))
    }

    fn boolean_call(&mut self, name: &str, arguments: Vec<Json>) -> Result<Json> {
        self.call(name, &Field::new("", DataType::Boolean, true), arguments)
    }

    pub fn all_of(&mut self, mut conditions: Vec<Json>) -> Result<Json> {
        match conditions.len() {
            0 => Ok(json!({ "literal": { "boolean": true } })),
            1 => Ok(conditions.remove(0)),
            _ => self.boolean_call("and", conditions),
        }
    }

    /// `plan`'s rows, each column as it is served.
    pub fn served_relation(&mut self, plan: &LogicalPlan) -> Result<Relation> {
        let relation = self.relation(plan)?;
        let held = |field: &Field| unsupported::reason(field).is_some();
        if !plan.schema().fields().iter().any(|f| held(f)) {
            return Ok(relation);
        }
        let items = (plan.schema().fields().iter().enumerate())
            .map(|(i, f)| if held(f) { self.null_or_empty(field(i)) } else { Ok(field(i)) })
            .collect::<Result<_>>()?;
        Ok(project(relation, items))
    }

    /// `NULL` where `value` is, and an empty text where it is not: the remote alone reads the value.
    fn null_or_empty(&mut self, value: Json) -> Result<Json> {
        let is_null = self.boolean_call("is_null", vec![value])?;
        Ok(json!({ "ifThen": {
            "ifs": [{ "if": is_null, "then": { "literal": { "null": nullable("string") } } }],
            "else": { "literal": { "string": "" } }
        } }))
    }

    /// Its columns of a type the remote does not support are as the remote has them.
    fn relation(&mut self, plan: &LogicalPlan) -> Result<Relation> {
        if let Some((scan, visible)) = split::scan(plan) {
            return self.scan(scan, visible);
        }
        match plan {
            LogicalPlan::SubqueryAlias(alias) => self.relation(&alias.input),
            LogicalPlan::Repartition(repartition) => self.relation(&repartition.input),
            LogicalPlan::Projection(projection) => {
                let input = self.relation(&projection.input)?;
                let items = self.over(&projection.expr, &projection.input)?;
                Ok(project(input, items))
            }
            LogicalPlan::Filter(f) => {
                let input = self.relation(&f.input)?;
                let condition = self.over(std::slice::from_ref(&f.predicate), &f.input)?.remove(0);
                Ok(filter(input, condition))
            }
            LogicalPlan::Sort(sort) => {
                let input = self.relation(&sort.input)?;
                let sorts = self.sorts(&sort.expr, &scope_of(&sort.input))?;
                let sorted =
                    Relation { json: json!({ "sort": { "input": input.json, "sorts": sorts } }), width: input.width };
                Ok(if sort.fetch.is_some() { limit(sorted, 0, sort.fetch) } else { sorted })
            }
            LogicalPlan::Limit(l) => {
                let (FetchType::Literal(fetch), SkipType::Literal(skip)) = (l.get_fetch_type()?, l.get_skip_type()?)
                else {
                    return unsupported("a computed LIMIT");
                };
                Ok(limit(self.relation(&l.input)?, skip, fetch))
            }
            LogicalPlan::Distinct(Distinct::All(input)) => {
                let width = input.schema().fields().len();
                let input = self.relation(input)?;
                aggregate(input, (0..width).map(field).collect(), Vec::new())
            }
            LogicalPlan::Aggregate(a) => {
                let input = self.relation(&a.input)?;
                let groups = self.over(&a.group_expr, &a.input)?;
                let scope = scope_of(&a.input);
                let measures = a.aggr_expr.iter().map(|e| self.measure(e, &scope)).collect::<Result<_>>()?;
                aggregate(input, groups, measures)
            }
            LogicalPlan::Window(window) => {
                let input = self.relation(&window.input)?;
                if input.width != window.input.schema().fields().len() {
                    return unsupported("a window over no columns");
                }
                let scope = scope_of(&window.input);
                let windows = window.window_expr.iter().map(|e| self.window(e, &scope)).collect::<Result<Vec<_>>>()?;
                let width = input.width + windows.len();
                Ok(Relation { json: json!({ "project": { "input": input.json, "expressions": windows } }), width })
            }
            LogicalPlan::Union(union) => {
                let width = plan.schema().fields().len();
                let inputs = union.inputs.iter().map(|i| self.relation(i)).collect::<Result<Vec<_>>>()?;
                if width == 0 || inputs.iter().any(|i| i.width != width) {
                    return unsupported("a union of no columns");
                }
                let inputs: Vec<Json> = inputs.into_iter().map(|i| i.json).collect();
                Ok(Relation { json: json!({ "set": { "inputs": inputs, "op": "SET_OP_UNION_ALL" } }), width })
            }
            LogicalPlan::Join(join) => self.join(join),
            other => unsupported(format!("a {} node", other.display())),
        }
    }

    /// The rows a client may see of a scan's table, then its filters, then its columns.
    fn scan(&mut self, scan: &TableScan, visible: Option<&Expr>) -> Result<Relation> {
        let mut names: Vec<String> = scan.projected_schema.fields().iter().map(|f| f.name().clone()).collect();
        let projected = names.len();
        for column in scan.filters.iter().flat_map(Expr::column_refs) {
            if !names.contains(&column.name) {
                names.push(column.name.clone());
            }
        }
        let table = self.table(scan)?;
        let mut read = self.read_as(&scan.table_name, table, &names, visible, false)?;
        if !scan.filters.is_empty() {
            let schema = DFSchema::try_from_qualified_schema(scan.table_name.clone(), &scan.source.schema())?;
            let place = |c: &Column| place_of(&names, &c.name);
            let scope = Scope { place: Some(&place), schema: &schema };
            let conditions = scan.filters.iter().map(|f| self.expression(f, &scope)).collect::<Result<_>>()?;
            let condition = self.all_of(conditions)?;
            read = filter(read, condition);
        }
        if names.len() > projected && projected > 0 {
            read = project(read, (0..projected).map(field).collect());
        }
        if scan.fetch.is_some() || scan.skip.is_some() {
            read = limit(read, scan.skip.unwrap_or(0), scan.fetch);
        }
        Ok(read)
    }

    /// `names` of the rows of `table` that meet `visible`. With no names, it still has a column, for the rows to count.
    pub fn read(
        &mut self,
        name: &datafusion::common::TableReference,
        table: &[types::Column],
        names: &[String],
        visible: Option<&Expr>,
    ) -> Result<Relation> {
        self.read_as(name, table, names, visible, true)
    }

    /// `read`, with a column of a type the remote does not support as only whether it is NULL where `as_served`.
    fn read_as(
        &mut self,
        name: &datafusion::common::TableReference,
        table: &[types::Column],
        names: &[String],
        visible: Option<&Expr>,
        as_served: bool,
    ) -> Result<Relation> {
        let columns = served(table);
        let visible = visible.map(|v| typed(v, columns.arrow())).transpose()?;
        let mut read: Vec<String> = names.to_vec();
        for column in visible.iter().flat_map(Expr::column_refs) {
            if !read.contains(&column.name) {
                read.push(column.name.clone());
            }
        }
        if read.is_empty() {
            read.extend(table.first().map(|c| c.name.clone()));
        }
        let mut places = Vec::new();
        let mut casts = false;
        let mut items = Vec::new();
        for (i, column) in read.iter().enumerate() {
            match table.iter().position(|c| c.name == *column) {
                Some(place) if table[place].unsupported.is_none() => {
                    places.push(json!({ "field": place }));
                    casts |= table[place].cast;
                    items.push(field_as(i, Some(&table[place])));
                }
                Some(place) if as_served => {
                    places.push(json!({ "field": place }));
                    casts = true;
                    items.push(self.null_or_empty(field(i))?);
                }
                Some(place) => {
                    places.push(json!({ "field": place }));
                    items.push(field(i));
                }
                None if column == ROW_ID => {
                    places.push(json!({ "field": table.len() }));
                    items.push(field(i));
                }
                None => return Err(DataFusionError::Plan(format!("{name} has no column {column}"))),
            }
        }
        let names_of: Vec<&str> = table.iter().map(|c| c.name.as_str()).collect();
        let types: Vec<&Json> = table.iter().map(|c| &c.remote).collect();
        let json = json!({ "read": {
            "baseSchema": { "names": names_of, "struct": { "types": types, "nullability": "NULLABILITY_REQUIRED" } },
            "projection": { "select": { "structItems": places } },
            "namedTable": { "names": [name.schema().unwrap_or("main"), name.table()] },
        } });
        let mut relation = Relation { json, width: read.len() };
        if casts {
            relation = project(relation, items);
        }
        if let Some(visible) = visible {
            let schema = DFSchema::try_from(columns.arrow().as_ref().clone())?;
            let place = |c: &Column| place_of(&read, &c.name);
            let condition = self.expression(&visible, &Scope { place: Some(&place), schema: &schema })?;
            // `Granted` is over a read itself, and its condition over the remote's columns.
            if self.granted && !casts {
                relation =
                    Relation { json: extension::Granted { condition }.over(relation.json), width: relation.width };
            } else {
                self.unfenced = true;
                relation = filter(relation, condition);
            }
            if read.len() > names.len().max(1) {
                relation = project(relation, (0..names.len().max(1)).map(field).collect());
            }
        }
        Ok(relation)
    }

    fn join(&mut self, join: &Join) -> Result<Relation> {
        let (left, right) = (self.relation(&join.left)?, self.relation(&join.right)?);
        // Those that keep the right side's rows are the same with the sides changed over.
        let (kind, swapped) = match join.join_type {
            JoinType::Inner => ("INNER", false),
            JoinType::Left => ("LEFT", false),
            JoinType::Right => ("RIGHT", false),
            JoinType::Full => ("OUTER", false),
            JoinType::LeftSemi => ("LEFT_SEMI", false),
            JoinType::RightSemi => ("LEFT_SEMI", true),
            JoinType::LeftAnti => ("LEFT_ANTI", false),
            JoinType::RightAnti => ("LEFT_ANTI", true),
            JoinType::LeftMark => ("LEFT_MARK", false),
            JoinType::RightMark => ("LEFT_MARK", true),
        };
        let mark = matches!(join.join_type, JoinType::LeftMark | JoinType::RightMark);
        // A remote marks a row as `IN` does, null where it cannot tell, if it compares by `=`.
        let marks_as_in = join.null_equality == NullEquality::NullEqualsNothing;
        if join.null_aware != (mark && marks_as_in) || join.null_aware && (join.on.len() != 1 || join.filter.is_some())
        {
            return unsupported("this comparison with nulls");
        }
        if mark && !join.null_aware && join.filter.is_some() {
            return unsupported("this EXISTS");
        }
        let (kept, other) = if swapped { (&join.right, &join.left) } else { (&join.left, &join.right) };
        let (first, second) = if swapped { (right, left) } else { (left, right) };
        let keeps_one = !matches!(join.join_type, JoinType::Inner | JoinType::Left | JoinType::Right | JoinType::Full);
        if (first.width != kept.schema().fields().len() && (mark || !keeps_one))
            || (second.width != other.schema().fields().len() && !keeps_one)
        {
            return unsupported("a join of no columns");
        }
        let offset = first.width;
        let place = |c: &Column| match (kept.schema().maybe_index_of_column(c), other.schema().maybe_index_of_column(c))
        {
            (Some(_), Some(_)) => unsupported("a column both sides of a join have"),
            (Some(i), None) => Ok(field(i)),
            (None, Some(i)) => Ok(field(offset + i)),
            (None, None) => Err(DataFusionError::Plan(format!("no column {c}"))),
        };
        let mut conditions = Vec::new();
        let equal = match join.null_equality {
            NullEquality::NullEqualsNothing => "equal",
            NullEquality::NullEqualsNull => "is_not_distinct_from",
        };
        for (l, r) in &join.on {
            require_same_type(&l.to_field(join.left.schema())?.1, &r.to_field(join.right.schema())?.1)?;
            let l = self.over(std::slice::from_ref(l), &join.left)?.remove(0);
            let r = self.over(std::slice::from_ref(r), &join.right)?.remove(0);
            let (near, mut far) = if swapped { (r, l) } else { (l, r) };
            shift(&mut far, offset);
            conditions.push(self.boolean_call(equal, vec![near, far])?);
        }
        if let Some(condition) = &join.filter {
            let schema = join.left.schema().join(join.right.schema())?;
            conditions.push(self.expression(condition, &Scope { place: Some(&place), schema: &schema })?);
        }
        let width = match (keeps_one, mark) {
            (true, true) => first.width + 1,
            (true, false) => first.width,
            _ => first.width + second.width,
        };
        if conditions.is_empty() && join.join_type == JoinType::Inner {
            return Ok(Relation { json: json!({ "cross": { "left": first.json, "right": second.json } }), width });
        }
        let on = self.all_of(conditions)?;
        let json = json!({ "join": {
            "left": first.json, "right": second.json, "expression": on, "type": format!("JOIN_TYPE_{kind}")
        } });
        Ok(Relation { json, width })
    }

    /// Expressions over the columns of `input`.
    fn over(&mut self, exprs: &[Expr], input: &LogicalPlan) -> Result<Vec<Json>> {
        let scope = scope_of(input);
        exprs.iter().map(|e| self.expression(e, &scope)).collect()
    }

    fn sorts(&mut self, keys: &[SortExpr], scope: &Scope) -> Result<Vec<Json>> {
        let key = |key: &SortExpr| {
            let order = if key.asc { "ASC" } else { "DESC" };
            let nulls = if key.nulls_first { "FIRST" } else { "LAST" };
            let expr = self.expression(&key.expr, scope)?;
            Ok(json!({ "expr": expr, "direction": format!("SORT_DIRECTION_{order}_NULLS_{nulls}") }))
        };
        keys.iter().map(key).collect()
    }

    /// The call an aggregate is: its name's number, its arguments and its type.
    fn aggregated(&mut self, call: &AggregateFunction, scope: &Scope) -> Result<Json> {
        self.require_functions(&Expr::AggregateFunction(call.clone()), scope)?;
        let params = &call.params;
        if !params.order_by.is_empty() || params.null_treatment.is_some_and(|n| n != NullTreatment::RespectNulls) {
            return unsupported("an ordered aggregate");
        }
        let name = call.func.name();
        let counts_rows = name == "count" && matches!(&params.args[..], [Expr::Literal(value, _)] if !value.is_null());
        let arguments = if counts_rows && !params.distinct {
            Vec::new()
        } else {
            params.args.iter().map(|a| self.expression(a, scope)).collect::<Result<Vec<_>>>()?
        };
        let (_, returns) = Expr::AggregateFunction(call.clone()).to_field(scope.schema)?;
        let reference = self.declare_function(name);
        Ok(json!({
            "functionReference": reference,
            "outputType": type_of(&returns)?,
            "invocation": if params.distinct { "AGGREGATION_INVOCATION_DISTINCT" } else { "AGGREGATION_INVOCATION_ALL" },
            "arguments": arguments.into_iter().map(|a| json!({ "value": a })).collect::<Vec<_>>(),
        }))
    }

    fn measure(&mut self, expr: &Expr, scope: &Scope) -> Result<Json> {
        match expr {
            Expr::Alias(alias) => self.measure(&alias.expr, scope),
            Expr::AggregateFunction(call) => {
                let mut measure = self.aggregated(call, scope)?;
                measure["phase"] = "AGGREGATION_PHASE_INITIAL_TO_RESULT".into();
                let mut whole = json!({ "measure": measure });
                if let Some(condition) = &call.params.filter {
                    whole["filter"] = self.expression(condition, scope)?;
                }
                Ok(whole)
            }
            other => unsupported(format!("the aggregate {other}")),
        }
    }

    fn window(&mut self, expr: &Expr, scope: &Scope) -> Result<Json> {
        let call = match expr {
            Expr::Alias(alias) => return self.window(&alias.expr, scope),
            Expr::WindowFunction(call) => call,
            other => return unsupported(format!("the window {other}")),
        };
        let params = &call.params;
        if params.filter.is_some()
            || params.distinct
            || params.null_treatment.is_some_and(|n| n != NullTreatment::RespectNulls)
        {
            return unsupported("this window");
        }
        let mut window = match &call.fun {
            WindowFunctionDefinition::AggregateUDF(function) => self.aggregated(
                &AggregateFunction::new_udf(Arc::clone(function), params.args.clone(), false, None, vec![], None),
                scope,
            )?,
            WindowFunctionDefinition::WindowUDF(function)
                if ["row_number", "rank", "dense_rank", "percent_rank", "cume_dist"].contains(&function.name()) =>
            {
                let reference = self.declare_function(function.name());
                let fraction = ["percent_rank", "cume_dist"].contains(&function.name());
                json!({
                    "functionReference": reference,
                    "outputType": nullable(if fraction { "fp64" } else { "i64" }),
                    "invocation": "AGGREGATION_INVOCATION_ALL",
                    "arguments": [],
                })
            }
            other => return unsupported(format!("the window function {other}")),
        };
        let bound = |bound: &WindowFrameBound| match bound {
            WindowFrameBound::CurrentRow => Ok(json!({ "currentRow": {} })),
            WindowFrameBound::Preceding(v) | WindowFrameBound::Following(v) if v.is_null() => {
                Ok(json!({ "unbounded": {} }))
            }
            _ => unsupported("a window of so many rows"),
        };
        let frame = &params.window_frame;
        window["boundsType"] = match frame.units {
            WindowFrameUnits::Rows => "BOUNDS_TYPE_ROWS".into(),
            WindowFrameUnits::Range => "BOUNDS_TYPE_RANGE".into(),
            WindowFrameUnits::Groups => return unsupported("a window of groups"),
        };
        window["lowerBound"] = bound(&frame.start_bound)?;
        window["upperBound"] = bound(&frame.end_bound)?;
        let partitions = params.partition_by.iter().map(|e| self.expression(e, scope)).collect::<Result<Vec<_>>>()?;
        window["partitions"] = partitions.into();
        window["sorts"] = self.sorts(&params.order_by, scope)?.into();
        Ok(json!({ "windowFunction": window }))
    }

    fn require_functions(&self, expr: &Expr, scope: &Scope) -> Result<()> {
        let has = |name: &str, args: &[Type]| {
            // Whatever it counts.
            let args = if name == "count" { vec![Type::Int(Int::I64)] } else { args.to_vec() };
            self.calls.contains(&(name.to_owned(), args))
        };
        match undeclared(expr, scope.schema, has)? {
            Some(call) => unsupported(format!("the function {call}")),
            None => Ok(()),
        }
    }

    pub fn expression(&mut self, expr: &Expr, scope: &Scope) -> Result<Json> {
        self.require_functions(expr, scope)?;
        self.expression_unchecked(expr, scope)
    }

    fn expression_unchecked(&mut self, expr: &Expr, scope: &Scope) -> Result<Json> {
        let of = |e: &Expr| e.to_field(scope.schema).map(|(_, field)| field.as_ref().clone());
        match expr {
            Expr::Alias(alias) => self.expression_unchecked(&alias.expr, scope),
            Expr::Column(column) => place_in(column, scope),
            Expr::Literal(value, metadata) => literal(value, metadata.as_ref()),
            Expr::Not(e) => {
                let e = self.expression_unchecked(e, scope)?;
                self.boolean_call("not", vec![e])
            }
            Expr::IsNull(e) => {
                let e = self.expression_unchecked(e, scope)?;
                self.boolean_call("is_null", vec![e])
            }
            Expr::IsNotNull(e) => {
                let e = self.expression_unchecked(e, scope)?;
                self.boolean_call("is_not_null", vec![e])
            }
            Expr::BinaryExpr(BinaryExpr { left, op, right }) => {
                let name = match op {
                    Operator::Eq => "equal",
                    Operator::NotEq => "not_equal",
                    Operator::Lt => "lt",
                    Operator::LtEq => "lte",
                    Operator::Gt => "gt",
                    Operator::GtEq => "gte",
                    Operator::And => "and",
                    Operator::Or => "or",
                    Operator::IsDistinctFrom => "is_distinct_from",
                    Operator::IsNotDistinctFrom => "is_not_distinct_from",
                    Operator::Plus => "add",
                    Operator::Minus => "subtract",
                    Operator::Multiply => "multiply",
                    Operator::Divide => "divide",
                    other => return unsupported(format!("the operator {other}")),
                };
                require_same_type(&of(left)?, &of(right)?)?;
                let sides = vec![self.expression_unchecked(left, scope)?, self.expression_unchecked(right, scope)?];
                self.call(name, &of(expr)?, sides)
            }
            Expr::Like(like) => {
                let pattern = match &*like.pattern {
                    Expr::Literal(v, _) => v.try_as_str().flatten(),
                    _ => None,
                };
                let escape = like.escape_char.filter(|c| pattern.is_some_and(|p| p.contains(*c)));
                if like.negated || like.case_insensitive || pattern.is_none() || escape.is_some() && !self.escapes {
                    return unsupported("this LIKE");
                }
                let sides = vec![
                    self.expression_unchecked(&like.expr, scope)?,
                    self.expression_unchecked(&like.pattern, scope)?,
                ];
                let mut call = self.boolean_call("like", sides)?;
                if let Some(escape) = escape {
                    call["scalarFunction"]["options"] =
                        json!([{ "name": COMPAT_ESCAPE, "preference": [escape.to_string()] }]);
                }
                Ok(call)
            }
            Expr::InList(InList { expr: value, list, negated }) => {
                let kind = of(value)?;
                list.iter().try_for_each(|option| require_same_type(&kind, &of(option)?))?;
                let value = self.expression_unchecked(value, scope)?;
                let options = list.iter().map(|o| self.expression_unchecked(o, scope)).collect::<Result<Vec<_>>>()?;
                let found = json!({ "singularOrList": { "value": value, "options": options } });
                if *negated { self.boolean_call("not", vec![found]) } else { Ok(found) }
            }
            Expr::Case(case) => {
                let mut ifs = Vec::new();
                for (when, then) in &case.when_then_expr {
                    let when = match &case.expr {
                        None => self.expression_unchecked(when, scope)?,
                        Some(value) => {
                            require_same_type(&of(value)?, &of(when)?)?;
                            let sides =
                                vec![self.expression_unchecked(value, scope)?, self.expression_unchecked(when, scope)?];
                            self.boolean_call("equal", sides)?
                        }
                    };
                    ifs.push(json!({ "if": when, "then": self.expression_unchecked(then, scope)? }));
                }
                let mut whole = json!({ "ifs": ifs });
                whole["else"] = match &case.else_expr {
                    Some(otherwise) => self.expression_unchecked(otherwise, scope)?,
                    None => json!({ "literal": { "null": type_of(&of(expr)?)? } }),
                };
                Ok(json!({ "ifThen": whole }))
            }
            // The remote casts the column from its own type.
            Expr::ScalarFunction(_)
                if let Some((Expr::Column(column), _, to)) = cast_call(expr)
                    && (scope.schema.qualified_field_from_column(column))
                        .is_ok_and(|(_, f)| unsupported::reason(f).is_some()) =>
            {
                Ok(cast(place_in(column, scope)?, &type_of(&to.field("", true))?))
            }
            Expr::Cast(c) => {
                let (from, to) = (of(&c.expr)?, &c.field);
                let input = self.expression_unchecked(&c.expr, scope)?;
                let (from_type, to_type) = (Type::try_from(&from), Type::try_from(to.as_ref()));
                let (Ok(from_type), Ok(to_type)) = (from_type, to_type) else {
                    return unsupported(format!("a cast of {} to {}", from.data_type(), to.data_type()));
                };
                if from_type == to_type {
                    return Ok(input);
                }
                if !casts_alike_everywhere(&from_type, &to_type) {
                    return unsupported(format!("a cast of {from_type} to {to_type}"));
                }
                Ok(cast(input, &type_of(to)?))
            }
            Expr::ScalarFunction(call) if ["upper", "lower", "coalesce"].contains(&call.name()) => {
                let kinds = call.args.iter().map(of).collect::<Result<Vec<_>>>()?;
                kinds.windows(2).try_for_each(|pair| require_same_type(&pair[0], &pair[1]))?;
                let arguments = call.args.iter().map(|a| self.expression_unchecked(a, scope)).collect::<Result<_>>()?;
                self.call(call.name(), &of(expr)?, arguments)
            }
            other => unsupported(format!("the expression {other}")),
        }
    }
}

fn place_in(column: &Column, scope: &Scope) -> Result<Json> {
    match scope.place {
        Some(place) => place(column),
        None => Ok(field(scope.schema.index_of_column(column)?)),
    }
}

fn type_of(field: &Field) -> Result<Json> {
    substrait(field).or_else(|_| unsupported(format!("the type {}", field.data_type())))
}

fn place_of(names: &[String], name: &str) -> Result<Json> {
    let place = names.iter().position(|n| n == name);
    place.map(field).ok_or_else(|| DataFusionError::Plan(format!("no column {name}")))
}

fn scope_of(input: &LogicalPlan) -> Scope<'_> {
    Scope { place: None, schema: input.schema() }
}

fn require_same_type(left: &Field, right: &Field) -> Result<()> {
    match (Type::try_from(left), Type::try_from(right)) {
        (Ok(left), Ok(right)) if left == right => Ok(()),
        _ => unsupported(format!("{} beside {}", left.data_type(), right.data_type())),
    }
}

/// A cast that fails on no value, and gives the same one everywhere.
fn casts_alike_everywhere(from: &Type, to: &Type) -> bool {
    let signed = [Int::I8, Int::I16, Int::I32, Int::I64];
    let whole = |of: &Type| match of {
        Type::Int(int) => signed.iter().position(|i| i == int),
        _ => None,
    };
    match (whole(from), whole(to)) {
        (Some(from), Some(to)) => from < to,
        (Some(_), None) => *to == Type::Float(Float::F64) || *to == Type::Text,
        _ => *from == Type::Float(Float::F32) && *to == Type::Float(Float::F64),
    }
}

fn aggregate(input: Relation, groups: Vec<Json>, measures: Vec<Json>) -> Result<Relation> {
    let width = groups.len() + measures.len();
    if width == 0 {
        return unsupported("an aggregate of nothing");
    }
    let groupings = if groups.is_empty() { json!([]) } else { json!([{ "groupingExpressions": groups }]) };
    let json = json!({ "aggregate": { "input": input.json, "groupings": groupings, "measures": measures } });
    Ok(Relation { json, width })
}

/// The columns an expression names, `offset` places further on.
fn shift(node: &mut Json, offset: usize) {
    match node {
        Json::Object(map) => {
            if let Some(place) = map.get_mut("structField").and_then(|f| f.get_mut("field")) {
                *place = (place.as_u64().unwrap_or(0) + offset as u64).into();
                return;
            }
            map.values_mut().for_each(|v| shift(v, offset));
        }
        Json::Array(items) => items.iter_mut().for_each(|v| shift(v, offset)),
        _ => {}
    }
}

/// `metadata` labels it as its type, where its Arrow type alone does not tell it.
fn literal(value: &ScalarValue, metadata: Option<&FieldMetadata>) -> Result<Json> {
    let data_type = value.data_type();
    let field = Field::new("", data_type.clone(), true);
    let field = match metadata {
        Some(metadata) => field.with_metadata(metadata.to_hashmap()),
        None => field,
    };
    if value.is_null() {
        return Ok(json!({ "literal": { "null": type_of(&field)? } }));
    }
    let of = Type::try_from(&field).ok();
    match of.map(|of| Ok::<_, DataFusionError>(constant(&of, &value.to_array()?))).transpose()?.flatten() {
        Some(constant) => Ok(constant),
        None => unsupported(format!("a {data_type} literal")),
    }
}

/// Whether `expr` may fail on some row. Of what is written at all, only whole numbers may, where a sum is too large.
fn can_fail(expr: &Expr) -> Result<bool> {
    let arithmetic = |op: &Operator| matches!(op, Operator::Plus | Operator::Minus | Operator::Multiply);
    expr.exists(|e| Ok(matches!(e, Expr::BinaryExpr(b) if arithmetic(&b.op))))
}

/// An error if `plan`, or one of `beside`, which are over its rows, may fail on a row the client may not see: the remote
/// may try it on one before it hides it, and what it says would tell of it.
pub fn refuse_if_errors_could_reveal_hidden_rows(plan: &LogicalPlan, beside: &[&Expr]) -> Result<()> {
    let (mut hides, mut fails) = (false, false);
    for expr in beside {
        fails |= can_fail(expr)?;
    }
    plan.apply_with_subqueries(|node| {
        hides |= split::scan(node).is_some_and(|(_, visible)| visible.is_some());
        node.apply_expressions(|e| {
            fails |= can_fail(e)?;
            Ok(TreeNodeRecursion::Continue)
        })
    })?;
    if hides && fails { unsupported("what may fail on a hidden row") } else { Ok(()) }
}

/// A read, whole; an error if any part of it is not for the remote. `granted`: whether the remote reads
/// `crossing.Granted`.
pub fn read_statement(
    plan: &LogicalPlan,
    tables: &Tables,
    calls: &Calls,
    escapes: bool,
    granted: bool,
) -> Result<Statement> {
    let mut writer = Writer::new(tables, calls, escapes, granted);
    let relation = writer.served_relation(plan)?;
    if writer.unfenced {
        refuse_if_errors_could_reveal_hidden_rows(plan, &[])?;
    }
    writer.statement(vec![Root { does: Operation::Read(relation.json), width: relation.width }])
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::datatypes::Schema;
    use datafusion::logical_expr::expr::Like;
    use datafusion::logical_expr::logical_plan::builder::table_source;
    use datafusion::logical_expr::{LogicalPlanBuilder, col, lit};

    use super::*;

    fn read(pattern: &str, escapes: bool) -> Result<Statement> {
        let schema = Schema::new(vec![Field::new("name", DataType::Utf8, true)]);
        let columns = schema.fields().iter().map(|f| types::Column::of(f).unwrap()).collect();
        let tables = Tables::from([(("main".to_owned(), "items".to_owned()), columns)]);
        let calls = Calls::from([("~~".to_owned(), vec![Type::Text, Type::Text])]);
        let like = Expr::Like(Like::new(false, Box::new(col("name")), Box::new(lit(pattern)), Some('\\'), false));
        let plan = LogicalPlanBuilder::scan("main.items", table_source(&schema), None)?.filter(like)?.build()?;
        read_statement(&plan, &tables, &calls, escapes, false)
    }

    #[test]
    fn like_that_escapes_is_sent_only_where_its_escape_is_understood() {
        assert!(read("a%", false).is_ok());
        assert!(read("%\\\\%", false).is_err());
        assert!(read("%\\\\%", true).is_ok());
    }
}
