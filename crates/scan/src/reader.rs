//! Reads a plan's relations and expressions as DataFusion's. A relation that is not served is refused, and so is a table
//! that is not there: what is not listed here cannot be reached.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};

use async_trait::async_trait;
use datafusion::arrow::datatypes::DataType;
use datafusion::catalog::TableProvider;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{DFSchema, NullEquality, ScalarValue, TableReference};
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::{FunctionRegistry, SessionState};
use datafusion::functions_window::expr_fn::row_number;
use datafusion::functions_window::row_number::row_number_udwf;
use datafusion::logical_expr::expr::{WindowFunction, WindowFunctionParams};
use datafusion::logical_expr::requalify_sides_if_needed;
use datafusion::logical_expr::{
    Expr, ExprSchemable, Join, JoinType, LogicalPlan, LogicalPlanBuilder, Projection, WindowFrame, WindowFrameBound,
    WindowFrameUnits, WindowFunctionDefinition, col, lit,
};
use datafusion_substrait::extensions::Extensions;
use datafusion_substrait::logical_plan::consumer::{
    DefaultSubstraitConsumer, SubstraitConsumer, from_aggregate_rel, from_join_rel, from_project_rel, from_read_rel,
    from_scalar_function, from_substrait_rel, from_substrait_rex, from_substrait_rex_vec, from_substrait_sorts,
};
use n6k_fusion_protocol::substrait::proto::expression::ScalarFunction;
use n6k_fusion_protocol::substrait::proto::expression::literal::LiteralType;
use n6k_fusion_protocol::substrait::proto::expression::{Literal, RexType};
use n6k_fusion_protocol::substrait::proto::read_rel::ReadType;
use n6k_fusion_protocol::substrait::proto::rel::RelType;
use n6k_fusion_protocol::substrait::proto::r#type::{Kind, UserDefined};
use n6k_fusion_protocol::substrait::proto::{
    AggregateRel, Expression, ExtensionLeafRel, ExtensionMultiRel, ExtensionSingleRel, ProjectRel, ReadRel, Rel,
    RelRoot, Type,
};
use n6k_fusion_protocol::substrait::proto::{JoinRel, join_rel};

use n6k_fusion_common::functions;
use n6k_fusion_common::typing::options;
use n6k_fusion_protocol::extension::{
    self, AsOfJoin, COMPAT_SINGLE_ROWS as SINGLE_ROWS, Compat, CteRef, DistinctOn, Granted, MaterializedCte,
    PositionalJoin, Relation,
};
use n6k_fusion_protocol::pbjson_types::Any;
use n6k_fusion_protocol::provider::Declared;
use n6k_fusion_protocol::substrait::proto::{Plan, plan_rel};

use crate::align::{aligned, aligned_expr};
use crate::calls;
use crate::error::{self, Error, ErrorKind, external};
use crate::fence::Fence;
use crate::like;
use crate::own::{AsOf, Does, Own, Pivot, Sample, is_ordered, ordered, orders_kept};
use crate::security::{check_calls, check_functions, check_logical};
use crate::series::Series;
use crate::single::AtMostOne;
use crate::table::{Tables, narrowed};
use crate::types::{self, InExpr, TypeError, of_substrait};
use crate::unnest;
use crate::unsupported;
use datafusion::datasource::{provider_as_source, source_as_provider};
use datafusion::logical_expr::TableScan;

/// How deep relations may be once a plan's CTEs stand where they are read: more could overflow the stack, which kills the
/// process.
const DEEPEST: usize = 1000;
/// How many relations and expressions the CTEs may then stand for: one that reads another twice, and so on, doubles with
/// each.
const MOST_OF_CTES: usize = 100_000;

/// Numbers the left rows of a single join.
const SINGLE_ROW: &str = "__n6k_single_row";
/// Numbers the rows a `DISTINCT ON` is of, as they were sorted.
const PLACE: &str = "__n6k_place";

fn invalid(message: impl Into<String>) -> DataFusionError {
    error::of(ErrorKind::Invalid, message)
}

fn refused(what: impl std::fmt::Display) -> DataFusionError {
    external(Error::refused(what))
}

#[derive(Clone, Copy, Default)]
struct Size {
    /// Of relations, where it reads now and at its most.
    depth: usize,
    deepest: usize,
    parts: usize,
}

struct Cte {
    number: u64,
    plan: LogicalPlan,
    size: Size,
}

#[derive(Default)]
struct Progress {
    size: Size,
    /// Those that may be read where it reads now.
    ctes: Vec<Cte>,
    of_ctes: usize,
    /// The tables it has read, as `(schema, table)`.
    named: Vec<(String, String)>,
}

pub fn extensions(declared: &Vec<Declared>) -> Result<Extensions> {
    let extensions = Extensions::try_from(declared)?;
    if !extensions.type_variations.is_empty() {
        return Err(error::of(ErrorKind::NotImplemented, "n6k-fusion does not serve variations of types"));
    }
    Ok(extensions)
}

fn is_listed(name: &str) -> bool {
    functions::of_substrait(options::bare(name)).is_some()
}

/// `expr`, cast to the type its plan says it is, where it is another.
fn as_planned(expr: Expr, planned: Option<&Type>, schema: &DFSchema) -> Result<Expr> {
    let Some(planned) = planned.and_then(|of| of_substrait(of).ok()) else { return Ok(expr) };
    let of = types::Type::try_from(expr.to_field(schema)?.1.as_ref()).map_err(external)?;
    Ok(if of == planned { expr } else { planned.cast(&of, expr) })
}

/// The one relation of `plan`.
pub fn root(plan: Plan) -> Result<RelRoot> {
    let mut relations = plan.relations.into_iter().filter_map(|relation| relation.rel_type);
    match (relations.next(), relations.next()) {
        (Some(plan_rel::RelType::Root(root)), None) => Ok(root),
        (Some(plan_rel::RelType::Rel(relation)), None) => Ok(RelRoot { input: Some(relation), names: Vec::new() }),
        _ => Err(invalid("a plan to read has one relation")),
    }
}

/// `detail` as an `R`; `None` if it is another.
fn detail<R: Relation + serde::de::DeserializeOwned>(detail: &Any) -> Result<Option<R>> {
    if extension::name_of(detail).map_err(external)? != R::NAME {
        return Ok(None);
    }
    extension::read(detail).map(Some).map_err(external)
}

pub struct Reader<'a> {
    /// DataFusion's own, for what it keeps of the scopes it is in.
    inner: DefaultSubstraitConsumer<'a>,
    tables: &'a Tables,
    progress: Mutex<Progress>,
}

impl<'a> Reader<'a> {
    fn compat_of(join: &JoinRel) -> Result<Option<Compat>> {
        let Some(enhancement) = join.advanced_extension.as_ref().and_then(|a| a.enhancement.as_ref()) else {
            return Ok(None);
        };
        match detail(enhancement)? {
            Some(compat) => Ok(Some(compat)),
            None => Err(invalid("a join's enhancement is crossing.Compat or nothing")),
        }
    }

    /// `compat_single_rows`: whether any one of the right rows a left row meets will do, as with DuckDB's
    /// `scalar_subquery_error_on_multiple_rows = false`, in place of an error.
    fn any_single_row(join: &JoinRel) -> Result<bool> {
        let mut any = false;
        for option in Self::compat_of(join)?.into_iter().flat_map(|compat| compat.options) {
            if option.name != SINGLE_ROWS {
                return Err(invalid(format!("a single join takes no option {:?}", option.name)));
            }
            any = match &option.preference[..] {
                [value] if value == "error" => false,
                [value] if value == "any" => true,
                values => {
                    let said = format!("n6k-fusion does not do {SINGLE_ROWS} {}", values.join(", "));
                    return Err(error::of(ErrorKind::NotImplemented, said));
                }
            };
        }
        Ok(any)
    }

    /// DuckDB's single join, as a left join whose left rows are numbered, and may each be met once at most.
    async fn single(&self, join: &JoinRel) -> Result<LogicalPlan> {
        let any = Self::any_single_row(join)?;
        let (Some(left), Some(right)) = (&join.left, &join.right) else {
            return Err(invalid("a join without both its inputs"));
        };
        let left = LogicalPlanBuilder::from(self.consume_rel(left).await?);
        let right = LogicalPlanBuilder::from(self.consume_rel(right).await?);
        let (left, right, _) = requalify_sides_if_needed(left, right)?;
        let condition = match &join.expression {
            Some(on) => self.consume_expression(on, &left.schema().join(right.schema())?).await?,
            None => lit(true),
        };
        let numbered = left.window(vec![row_number().alias(SINGLE_ROW)])?;
        let joined = numbered.join_on(right.build()?, JoinType::Left, vec![condition])?.build()?;
        let kept: Vec<Expr> =
            joined.schema().columns().into_iter().filter(|c| c.name != SINGLE_ROW).map(Expr::Column).collect();
        let checked = AtMostOne::over(joined, datafusion::common::Column::from_name(SINGLE_ROW), any);
        LogicalPlanBuilder::from(checked).project(kept)?.build()
    }

    pub fn new(extensions: &'a Extensions, state: &'a SessionState, tables: &'a Tables) -> Self {
        let inner = DefaultSubstraitConsumer::new(extensions, state);
        Self { inner, tables, progress: Mutex::default() }
    }

    fn progress(&self) -> MutexGuard<'_, Progress> {
        self.progress.lock().expect("progress lock poisoned")
    }

    pub async fn relation(&self, root: &RelRoot) -> Result<LogicalPlan> {
        let input = root.input.as_ref().ok_or_else(|| invalid("a plan without a relation"))?;
        let logical = renamed(self.consume_rel(input).await?, &root.names)?;
        check_logical(&logical, &self.progress().named)?;
        check_functions(&logical)?;
        let logical = calls::as_listed(logical)?;
        unsupported::refuse_any(logical.schema())?;
        let logical = like::plan_backslashed(logical)?;
        orders_kept(null_aware_in(aligned(logical)?)?)
    }

    /// An expression over the columns of `schema`.
    pub async fn expression(&self, expression: &Expression, schema: &DFSchema) -> Result<Expr> {
        let expr = self.consume_expression(expression, schema).await?;
        unsupported::check_expr(&expr, schema)?;
        check_calls(&expr, schema)?;
        let expr = like::expr_backslashed(expr)?.data;
        Ok(aligned_expr(expr.unalias(), schema)?.data)
    }

    async fn with_cte(&self, cte: &MaterializedCte, inputs: &[Rel]) -> Result<LogicalPlan> {
        let [definition, body] = inputs else {
            return Err(invalid("a CTE has a definition and a body"));
        };
        let before = std::mem::take(&mut self.progress().size);
        let plan = self.consume_rel(definition).await;
        let size = std::mem::replace(&mut self.progress().size, before);
        self.progress().ctes.push(Cte { number: cte.cte, plan: plan?, size });
        let read = self.consume_rel(body).await;
        self.progress().ctes.pop();
        read
    }

    fn cte(&self, reference: &CteRef) -> Result<LogicalPlan> {
        let mut progress = self.progress();
        let cte = progress.ctes.iter().rev().find(|cte| cte.number == reference.cte);
        let Cte { plan, size, .. } = cte.ok_or_else(|| invalid("a CTE is read outside its body"))?;
        let (plan, size) = (plan.clone(), *size);
        progress.of_ctes = progress.of_ctes.saturating_add(size.parts);
        progress.size.parts = progress.size.parts.saturating_add(size.parts);
        progress.size.deepest = progress.size.deepest.max(progress.size.depth + size.deepest);
        if progress.of_ctes > MOST_OF_CTES {
            return Err(invalid("the plan is too large"));
        }
        if progress.size.deepest > DEEPEST {
            return Err(invalid("the plan is too deep"));
        }
        Ok(plan)
    }

    async fn first_of_each(&self, distinct: &DistinctOn, input: &Rel) -> Result<LogicalPlan> {
        let mut input = self.consume_rel(input).await?;
        let schema = Arc::clone(input.schema());
        let partition_by = from_substrait_rex_vec(self, &distinct.targets, &schema).await?;
        let mut order_by = from_substrait_sorts(self, &distinct.sorts, &schema).await?;
        let window_frame = WindowFrame::new_bounds(
            WindowFrameUnits::Range,
            WindowFrameBound::Preceding(ScalarValue::Null),
            WindowFrameBound::CurrentRow,
        );
        window_frame.regularize_order_bys(&mut order_by)?;
        if is_ordered(&input) {
            input = LogicalPlanBuilder::from(input).window([row_number().alias(PLACE)])?.build()?;
            order_by.push(col(PLACE).sort(true, false));
        }
        let number = Expr::from(WindowFunction {
            fun: WindowFunctionDefinition::WindowUDF(row_number_udwf()),
            params: WindowFunctionParams {
                args: Vec::new(),
                partition_by,
                order_by,
                window_frame,
                filter: None,
                null_treatment: None,
                distinct: false,
            },
        });
        let is_first = col(datafusion::common::Column::from_name(number.schema_name().to_string())).eq(lit(1_u64));
        let columns = schema.columns().into_iter().map(Expr::Column);
        LogicalPlanBuilder::from(input).window([number])?.filter(is_first)?.project(columns)?.build()
    }

    async fn pivoted(&self, says: extension::Pivot, input: &Rel) -> Result<LogicalPlan> {
        let input = self.consume_rel(input).await?;
        let mut empty = Vec::new();
        for value in &says.empty {
            match self.consume_expression(value, &DFSchema::empty()).await?.unalias() {
                Expr::Literal(value, _) => empty.push(value),
                _ => return Err(invalid("what a pivot has for no value is a constant")),
            }
        }
        let columns = says.group_count + says.pivot_values.len() * empty.len();
        if says.types.len() != columns {
            return Err(invalid(format!("a pivot of {columns} columns has {} types", says.types.len())));
        }
        let pivot = Pivot { groups: says.group_count, names: says.pivot_values, empty };
        Own::over(Does::Pivot(pivot), vec![input], Vec::new())
    }

    /// The rows of `read` that meet `condition`, below a fence: nothing of the client's runs on one it drops.
    async fn granted(&self, condition: &Expression, read: &Rel) -> Result<LogicalPlan> {
        if !matches!(read.rel_type, Some(RelType::Read(_))) {
            return Err(invalid("a Granted over what is not a read"));
        }
        let read = self.consume_rel(read).await?;
        let condition = self.consume_expression(condition, read.schema()).await?;
        // The table is read only where it holds, as its source is to know: reading a row can fail.
        let read = read.transform_down(|node| match node {
            LogicalPlan::TableScan(scan) => {
                let narrowed = source_as_provider(&scan.source).ok().and_then(|of| narrowed(&of, &condition));
                let narrowed = narrowed.ok_or_else(|| invalid("a Granted over what is not a table"))?;
                let source = provider_as_source(narrowed);
                Ok(Transformed::yes(LogicalPlan::TableScan(TableScan { source, ..scan })))
            }
            other => Ok(Transformed::no(other)),
        })?;
        Ok(Fence::over(LogicalPlanBuilder::from(read.data).filter(condition)?.build()?))
    }
}

#[async_trait]
impl SubstraitConsumer for Reader<'_> {
    async fn resolve_table_ref(&self, name: &TableReference) -> Result<Option<Arc<dyn TableProvider>>> {
        let (None, Some(schema)) = (name.catalog(), name.schema()) else {
            return Err(refused(format!("the table {name}")));
        };
        if let Some(why) = self.tables.why_broken(schema, name.table()) {
            return Err(invalid(why));
        }
        let table = self.tables.get(schema, name.table());
        let table = table.ok_or_else(|| refused(format!("the table {:?}", [schema, name.table()])))?;
        self.progress().named.push((schema.to_owned(), name.table().to_owned()));
        Ok(Some(table))
    }

    fn get_extensions(&self) -> &Extensions {
        self.inner.get_extensions()
    }

    fn get_function_registry(&self) -> &impl FunctionRegistry {
        self.inner.get_function_registry()
    }

    async fn consume_rel(&self, relation: &Rel) -> Result<LogicalPlan> {
        let kind = match &relation.rel_type {
            Some(
                RelType::Read(_)
                | RelType::Filter(_)
                | RelType::Fetch(_)
                | RelType::Aggregate(_)
                | RelType::Sort(_)
                | RelType::Join(_)
                | RelType::Project(_)
                | RelType::Set(_)
                | RelType::Cross(_)
                | RelType::ExtensionSingle(_)
                | RelType::ExtensionMulti(_)
                | RelType::ExtensionLeaf(_),
            )
            | None => None,
            Some(RelType::Reference(_)) => Some("reference"),
            Some(RelType::Write(_)) => Some("write"),
            Some(RelType::Ddl(_)) => Some("ddl"),
            Some(RelType::Update(_)) => Some("update"),
            Some(RelType::HashJoin(_)) => Some("hashJoin"),
            Some(RelType::MergeJoin(_)) => Some("mergeJoin"),
            Some(RelType::NestedLoopJoin(_)) => Some("nestedLoopJoin"),
            Some(RelType::Window(_)) => Some("window"),
            Some(RelType::Exchange(_)) => Some("exchange"),
            Some(RelType::Expand(_)) => Some("expand"),
        };
        if let Some(kind) = kind {
            return Err(refused(format!("a {kind} relation")));
        }
        {
            let size = &mut self.progress().size;
            size.parts += 1;
            size.depth += 1;
            size.deepest = size.deepest.max(size.depth);
            if size.deepest > DEEPEST {
                return Err(invalid("the plan is too deep"));
            }
        }
        let read = from_substrait_rel(self, relation).await;
        self.progress().size.depth -= 1;
        read
    }

    /// DuckDB pairs every row of one side with every row of the other by a join with no condition, of any type; DataFusion
    /// takes one only as an inner join.
    async fn consume_join(&self, join: &JoinRel) -> Result<LogicalPlan> {
        if join.r#type() == join_rel::JoinType::LeftSingle {
            return self.single(join).await;
        }
        if let Some(compat) = Self::compat_of(join)? {
            let names: Vec<&str> = compat.options.iter().map(|option| option.name.as_str()).collect();
            return Err(invalid(format!("only a single join takes {}", names.join(", "))));
        }
        if join.expression.is_some() || join.r#type() == join_rel::JoinType::Inner {
            return from_join_rel(self, join).await;
        }
        let always = Literal { literal_type: Some(LiteralType::Boolean(true)), ..Literal::default() };
        let always = Expression { rex_type: Some(RexType::Literal(always)) };
        from_join_rel(self, &JoinRel { expression: Some(Box::new(always)), ..join.clone() }).await
    }

    async fn consume_project(&self, project: &ProjectRel) -> Result<LogicalPlan> {
        unnest::rows(from_project_rel(self, project).await?)
    }

    async fn consume_scalar_function(&self, call: &ScalarFunction, schema: &DFSchema) -> Result<Expr> {
        let name = self.get_extensions().functions.get(&call.function_reference).cloned().unwrap_or_default();
        options::check_options(&name, call).map_err(external)?;
        let escape = options::escape_of(&name, call).map_err(external)?;
        Ok(match from_scalar_function(self, call, schema).await? {
            Expr::Like(mut like) if escape.is_some() => {
                like.escape_char = escape;
                Expr::Like(like)
            }
            Expr::ScalarFunction(of) => {
                let planned = call.output_type.as_ref().filter(|_| !is_listed(&name));
                as_planned(Expr::ScalarFunction(of), planned, schema)?
            }
            expr => expr,
        })
    }

    async fn consume_aggregate(&self, aggregate: &AggregateRel) -> Result<LogicalPlan> {
        let plan = from_aggregate_rel(self, aggregate).await?;
        let columns = plan.schema().columns();
        let Some(keys) = columns.len().checked_sub(aggregate.measures.len()) else { return Ok(plan) };
        let planned = |at: usize| {
            let call = aggregate.measures.get(at.checked_sub(keys)?)?.measure.as_ref()?;
            let name = self.get_extensions().functions.get(&call.function_reference)?;
            call.output_type.as_ref().filter(|_| !is_listed(name))
        };
        let mut is_cast = false;
        let mut exprs = Vec::new();
        for (at, column) in columns.into_iter().enumerate() {
            let own = Expr::Column(column.clone());
            let cast = as_planned(own.clone(), planned(at), plan.schema())?;
            let same = cast == own;
            is_cast |= !same;
            exprs.push(if same { own } else { cast.alias_qualified(column.relation, column.name) });
        }
        if is_cast { LogicalPlanBuilder::from(plan).project(exprs)?.build() } else { Ok(plan) }
    }

    async fn consume_expression(&self, expression: &Expression, schema: &DFSchema) -> Result<Expr> {
        self.progress().size.parts += 1;
        constant(from_substrait_rex(self, expression, schema).await?)
    }

    async fn consume_read(&self, read: &ReadRel) -> Result<LogicalPlan> {
        match &read.read_type {
            Some(ReadType::NamedTable(table)) if table.names.len() == 2 => {}
            Some(ReadType::NamedTable(table)) => return Err(refused(format!("the table {:?}", table.names))),
            Some(ReadType::VirtualTable(table)) => {
                self.progress().size.parts += table.expressions.iter().map(|row| row.fields.len()).sum::<usize>();
            }
            Some(ReadType::LocalFiles(_)) => return Err(refused("a localFiles relation")),
            Some(ReadType::ExtensionTable(_)) => return Err(refused("an extensionTable relation")),
            Some(ReadType::IcebergTable(_)) => return Err(refused("an icebergTable relation")),
            None => return Err(invalid("a read names no table")),
        }
        from_read_rel(self, read).await
    }

    async fn consume_extension_leaf(&self, leaf: &ExtensionLeafRel) -> Result<LogicalPlan> {
        match leaf.detail.as_ref().map(detail::<CteRef>).transpose()?.flatten() {
            Some(reference) => self.cte(&reference),
            None => Err(invalid("an extension relation without its input")),
        }
    }

    async fn consume_extension_single(&self, single: &ExtensionSingleRel) -> Result<LogicalPlan> {
        let (Some(input), Some(says)) = (&single.input, &single.detail) else {
            return Err(invalid("an extension relation without its input or its detail"));
        };
        if let Some(distinct) = detail(says)? {
            return self.first_of_each(&distinct, input).await;
        }
        if let Some(series) = detail(says)? {
            return Series::over(self.consume_rel(input).await?, series);
        }
        if let Some(sample) = detail(says)? {
            let input = self.consume_rel(input).await?;
            return Own::over(Does::Sample(Sample::read(&sample)?), vec![input], Vec::new());
        }
        if let Some(pivot) = detail(says)? {
            return self.pivoted(pivot, input).await;
        }
        match detail::<Granted<Expression>>(says)? {
            Some(granted) => self.granted(&granted.condition, input).await,
            None => Err(invalid("an extension relation with one input")),
        }
    }

    async fn consume_extension_multi(&self, multi: &ExtensionMultiRel) -> Result<LogicalPlan> {
        let Some(says) = &multi.detail else { return Err(invalid("an extension relation without its detail")) };
        if let Some(cte) = detail(says)? {
            return self.with_cte(&cte, &multi.inputs).await;
        }
        let join = detail::<AsOfJoin>(says)?;
        if join.is_none() && detail::<PositionalJoin>(says)?.is_none() {
            return Err(invalid("an extension relation with several inputs"));
        }
        let [left, right] = &multi.inputs[..] else { return Err(invalid("a join is of two inputs")) };
        let left = LogicalPlanBuilder::from(self.consume_rel(left).await?);
        let right = LogicalPlanBuilder::from(self.consume_rel(right).await?);
        let (left, right, _) = requalify_sides_if_needed(left, right)?;
        let (left, right) = (left.build()?, right.build()?);
        let Some(AsOfJoin { kind, expression }) = join else {
            return Own::over(Does::Positional, vec![ordered(left)?, ordered(right)?], Vec::new());
        };
        let on = expression.ok_or_else(|| invalid("an as-of join without a condition"))?;
        let on = self.consume_expression(&on, &left.schema().join(right.schema())?).await?;
        let kind = match kind.as_str() {
            "JOIN_TYPE_INNER" => JoinType::Inner,
            "JOIN_TYPE_LEFT" => JoinType::Left,
            "JOIN_TYPE_RIGHT" => JoinType::Right,
            "JOIN_TYPE_OUTER" => JoinType::Full,
            other => return Err(error::of(ErrorKind::NotImplemented, format!("an as-of join is no {other:?}"))),
        };
        let (join, exprs) = AsOf::read(kind, on, left.schema(), right.schema())?;
        Own::over(Does::AsOf(join), vec![left, right], exprs)
    }

    /// What a type's Arrow form alone does not tell, such as that 16 bytes are a uuid.
    fn consume_type_metadata(&self, of: &Type) -> Result<Option<HashMap<String, String>>> {
        if !matches!(of.kind, Some(Kind::UserDefined(_))) {
            return Ok(None);
        }
        let Ok(of) = of_substrait(of) else {
            return Ok(None);
        };
        let labelled = of.field("", true);
        Ok((!labelled.metadata().is_empty())
            .then(|| labelled.metadata().iter().map(|(k, v)| (k.clone(), v.clone())).collect()))
    }

    fn consume_user_defined_type(&self, named: &UserDefined) -> Result<DataType> {
        let of = Type { kind: Some(Kind::UserDefined(named.clone())) };
        Ok(of_substrait(&of).map_err(external)?.storage())
    }

    fn push_outer_schema(&self, schema: Arc<DFSchema>) {
        self.inner.push_outer_schema(schema);
    }

    fn pop_outer_schema(&self) {
        self.inner.pop_outer_schema();
    }

    fn get_outer_schema(&self, steps_out: usize) -> Option<Arc<DFSchema>> {
        self.inner.get_outer_schema(steps_out)
    }
}

/// The client says most constants as a cast of their text, which DataFusion reads otherwise than it writes them.
fn constant(expr: Expr) -> Result<Expr> {
    let Expr::Cast(cast) = &expr else {
        return Ok(expr);
    };
    let (Expr::Literal(ScalarValue::Utf8(Some(text)), _), Ok(of)) =
        (&*cast.expr, types::Type::try_from(cast.field.as_ref()))
    else {
        return Ok(expr);
    };
    let value = of.read_constant(text).map_err(|error| match error {
        TypeError::NoConstant(_) => error::of(ErrorKind::NotImplemented, error.to_string()),
        error => external(error),
    })?;
    Ok(of.literal(ScalarValue::try_from_array(&value, 0)?))
}

/// `names`, each once: those that come again are called otherwise.
fn told_apart(names: &[String]) -> Vec<String> {
    let mut apart: Vec<String> = Vec::with_capacity(names.len());
    for (at, name) in names.iter().enumerate() {
        let name = if names[..at].contains(name) { format!("{name} n6k {at}") } else { name.clone() };
        apart.push(name);
    }
    apart
}

/// `plan` with its columns called `names`, but for those that come again. DataFusion would have names for a struct's fields too, which its type says.
fn renamed(plan: LogicalPlan, names: &[String]) -> Result<LogicalPlan> {
    let columns = plan.schema().fields();
    if names.is_empty() || columns.iter().map(|column| column.name()).eq(names) {
        return Ok(plan);
    }
    if columns.len() != names.len() {
        return Err(invalid(format!("a plan has {} names for {} columns", names.len(), columns.len())));
    }
    let names = told_apart(names);
    let (exprs, input) = match plan {
        LogicalPlan::Projection(projection) => (projection.expr, projection.input),
        other => (other.schema().columns().into_iter().map(Expr::Column).collect(), Arc::new(other)),
    };
    let exprs = exprs.into_iter().zip(names).map(|(expr, name)| match &expr {
        Expr::Column(column) if column.name == *name => Ok(expr),
        _ => expr.alias_if_changed(name.clone()),
    });
    Projection::try_new(exprs.collect::<Result<_>>()?, input).map(LogicalPlan::Projection)
}

/// The client sends `x IN (…)` as a mark join on `=`, whose mark is NULL where SQL's `IN` is, and
/// `EXISTS` as one on `IS NOT DISTINCT FROM`. DataFusion's reader tells them apart only by how
/// they compare nulls, and marks neither null-aware.
fn null_aware_in(plan: LogicalPlan) -> Result<LogicalPlan> {
    plan.transform_up_with_subqueries(|node| match node {
        LogicalPlan::Join(join)
            if join.join_type == JoinType::LeftMark
                && join.null_equality == NullEquality::NullEqualsNothing
                && !join.on.is_empty() =>
        {
            let null_aware_value_keys = join.on.len();
            let aware = Join { null_aware: true, null_aware_value_keys, ..join };
            Ok(Transformed::yes(LogicalPlan::Join(aware).recompute_schema()?))
        }
        other => Ok(Transformed::no(other)),
    })?
    .map_data(|plan| plan.transform_up(|node| node.recompute_schema().map(Transformed::yes)).map(|t| t.data))
    .map(|t| t.data)
}
