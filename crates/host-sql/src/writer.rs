//! Writes a plan as Substrait, and what DataFusion has no way to say there as the protocol does.

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, FieldRef};
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{DFSchema, DFSchemaRef, JoinType, ScalarValue, not_impl_err};
use datafusion::error::Result;
use datafusion::execution::SessionState;
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::logical_plan::{MaterializedCtePlan, Sort};
use datafusion::logical_expr::{
    Distinct, DistinctOn, Expr, Extension, LogicalPlan, Projection, SortExpr, Values, WindowFunctionDefinition, cast,
    lit, when,
};
use datafusion_substrait::extensions::Extensions;
use datafusion_substrait::logical_plan::producer::{
    DefaultSubstraitProducer, SubstraitProducer, from_literal, to_substrait_rel, to_substrait_rex,
};
use n6k_fusion_protocol::extension::{self, Relation};
use n6k_fusion_protocol::pbjson_types::Any;
use n6k_fusion_protocol::substrait::proto::rel::RelType;
use n6k_fusion_protocol::substrait::proto::sort_field::{SortDirection, SortKind};
use n6k_fusion_protocol::substrait::proto::{
    self, ExtensionLeafRel, ExtensionMultiRel, ExtensionSingleRel, PlanRel, Rel, RelRoot, SortField, plan_rel,
};
use n6k_fusion_scan::{Does, Own, Series};

pub struct Writer<'a>(DefaultSubstraitProducer<'a>);

/// `plan`, whose columns are called `names`.
pub fn plan(plan: LogicalPlan, state: &SessionState, names: Vec<String>) -> Result<proto::Plan> {
    let mut writer = Writer::new(state);
    let root = RelRoot { input: Some(*writer.handle_plan(&of_whole_rows(plan)?)?), names };
    let relation = PlanRel { rel_type: Some(plan_rel::RelType::Root(root)) };
    Ok(proto::Plan {
        version: Some(datafusion_substrait::substrait::version::version_with_producer("n6k-fusion")),
        extensions: writer.get_extensions().into(),
        relations: vec![relation],
        ..proto::Plan::default()
    })
}

/// `plan`, whose `DISTINCT ON`s give whole rows of their input, as the protocol's: what they are sorted by and select is
/// over those.
fn of_whole_rows(plan: LogicalPlan) -> Result<LogicalPlan> {
    let plan = plan.transform_up_with_subqueries(|node| {
        let LogicalPlan::Distinct(Distinct::On(distinct)) = node else { return Ok(Transformed::no(node)) };
        let DistinctOn { on_expr, select_expr, sort_expr, input, .. } = distinct;
        // `syntax` has put the ON before the ORDER BY.
        let sorts: Vec<SortExpr> = sort_expr.into_iter().flatten().skip(on_expr.len()).collect();
        let columns = input.schema().columns().into_iter().map(Expr::Column).collect();
        let whole = DistinctOn::try_new(on_expr, columns, None, input)?;
        let is_sorted = !sorts.is_empty();
        let whole = DistinctOn { sort_expr: is_sorted.then(|| sorts.clone()), ..whole };
        let mut rows = LogicalPlan::Distinct(Distinct::On(whole));
        if is_sorted {
            rows = LogicalPlan::Sort(Sort { expr: sorts, input: Arc::new(rows), fetch: None });
        }
        Projection::try_new(select_expr, Arc::new(rows)).map(|plan| Transformed::yes(LogicalPlan::Projection(plan)))
    })?;
    Ok(plan.data)
}

/// Those that leave out a row whose first argument is NULL.
const SKIPS_NULLS: [&str; 19] = [
    "avg",
    "bit_and",
    "bit_or",
    "bit_xor",
    "bool_and",
    "bool_or",
    "corr",
    "count",
    "covar_pop",
    "covar_samp",
    "max",
    "median",
    "min",
    "stddev",
    "stddev_pop",
    "string_agg",
    "sum",
    "var",
    "var_pop",
];

/// `plan`, whose filters of aggregates over a window, which Substrait cannot say, are in what those are of: it is NULL
/// for a row that is filtered out.
pub fn with_windows_unfiltered(plan: LogicalPlan) -> Result<LogicalPlan> {
    let plan = plan.transform_up_with_subqueries(|node| {
        let names = NamePreserver::new(&node);
        let node = node.map_expressions(|expr| {
            let saved = names.save(&expr);
            let unfiltered = expr.transform_up(|expr| {
                let Expr::WindowFunction(mut call) = expr else { return Ok(Transformed::no(expr)) };
                let WindowFunctionDefinition::AggregateUDF(function) = &call.fun else {
                    return Ok(Transformed::no(Expr::WindowFunction(call)));
                };
                if !SKIPS_NULLS.contains(&function.name()) || call.params.args.is_empty() {
                    return Ok(Transformed::no(Expr::WindowFunction(call)));
                }
                let Some(filter) = call.params.filter.take() else {
                    return Ok(Transformed::no(Expr::WindowFunction(call)));
                };
                let of = std::mem::take(&mut call.params.args[0]);
                call.params.args[0] = when(*filter, of).end()?;
                Ok(Transformed::yes(Expr::WindowFunction(call)))
            })?;
            Ok(unfiltered.update_data(|expr| saved.restore(expr)))
        })?;
        node.map_data(LogicalPlan::recompute_schema)
    })?;
    Ok(plan.data)
}

/// `plan`, in which a NULL that is of no type is a text, as in a client's plan. Its types are to be settled: one that
/// anything gives a type has it by then.
pub fn with_typed_nulls(plan: LogicalPlan) -> Result<LogicalPlan> {
    let plan = plan.transform_up_with_subqueries(|node| {
        let names = NamePreserver::new(&node);
        let node = node.map_expressions(|expr| {
            let saved = names.save(&expr);
            let typed = expr.transform_up(|expr| {
                Ok(match expr {
                    Expr::Literal(ScalarValue::Null, of) => {
                        Transformed::yes(Expr::Literal(ScalarValue::Utf8(None), of))
                    }
                    other => Transformed::no(other),
                })
            })?;
            Ok(typed.update_data(|expr| saved.restore(expr)))
        })?;
        node.map_data(|node| match node {
            LogicalPlan::Values(values) => {
                let fields = values.schema.iter().map(|(of, field)| {
                    let text = || Arc::new(field.as_ref().clone().with_data_type(DataType::Utf8));
                    (of.cloned(), if field.data_type().is_null() { text() } else { Arc::clone(field) })
                });
                let schema = DFSchema::new_with_metadata(fields.collect(), values.schema.metadata().clone())?;
                Ok(LogicalPlan::Values(Values { schema: Arc::new(schema), values: values.values }))
            }
            other => other.recompute_schema(),
        })
    })?;
    Ok(plan.data)
}

fn rel(of: RelType) -> Box<Rel> {
    Box::new(Rel { rel_type: Some(of) })
}

impl<'a> Writer<'a> {
    pub fn new(state: &'a SessionState) -> Self {
        Self(DefaultSubstraitProducer::new(state))
    }

    fn single(&mut self, input: &LogicalPlan, detail: Any) -> Result<Box<Rel>> {
        let input = Some(self.handle_plan(input)?);
        Ok(rel(RelType::ExtensionSingle(Box::new(ExtensionSingleRel { common: None, input, detail: Some(detail) }))))
    }

    fn multi(&mut self, inputs: [&LogicalPlan; 2], detail: Any) -> Result<Box<Rel>> {
        let inputs = inputs.into_iter().map(|input| Ok(*self.handle_plan(input)?)).collect::<Result<_>>()?;
        Ok(rel(RelType::ExtensionMulti(ExtensionMultiRel { common: None, inputs, detail: Some(detail) })))
    }

    fn sorts(&mut self, sorts: &[SortExpr], over: &DFSchemaRef) -> Result<Vec<SortField>> {
        let field = |sort: &SortExpr| {
            let direction = match (sort.asc, sort.nulls_first) {
                (true, true) => SortDirection::AscNullsFirst,
                (true, false) => SortDirection::AscNullsLast,
                (false, true) => SortDirection::DescNullsFirst,
                (false, false) => SortDirection::DescNullsLast,
            };
            let expr = Some(to_substrait_rex(self, &sort.expr, over)?);
            Ok(SortField { expr, sort_kind: Some(SortKind::Direction(direction.into())) })
        };
        sorts.iter().map(field).collect()
    }

    /// One that `of_whole_rows` has left.
    fn distinct_on(&mut self, distinct: &DistinctOn) -> Result<Box<Rel>> {
        let over = distinct.input.schema();
        let targets = distinct.on_expr.iter().map(|expr| to_substrait_rex(self, expr, over)).collect::<Result<_>>()?;
        let sorts = self.sorts(distinct.sort_expr.as_deref().unwrap_or_default(), over)?;
        self.single(&distinct.input, extension::DistinctOn { targets, sorts }.any())
    }

    fn own(&mut self, own: &Own) -> Result<Box<Rel>> {
        match (&own.does, &own.inputs[..]) {
            (Does::Sample(sample), [input]) => self.single(input, sample.says.any()),
            (Does::Positional, [left, right]) => self.multi([left, right], extension::PositionalJoin {}.any()),
            (Does::AsOf(join), [left, right]) => {
                let over = Arc::new(left.schema().join(right.schema())?);
                let kind = match join.kind() {
                    JoinType::Inner => "JOIN_TYPE_INNER",
                    JoinType::Left => "JOIN_TYPE_LEFT",
                    JoinType::Right => "JOIN_TYPE_RIGHT",
                    JoinType::Full => "JOIN_TYPE_OUTER",
                    other => return not_impl_err!("n6k-fusion does not write a {other} ASOF JOIN"),
                };
                let expression = Some(to_substrait_rex(self, &join.on(&own.exprs), &over)?);
                self.multi([left, right], extension::AsOfJoin { kind: kind.to_owned(), expression }.any())
            }
            _ => not_impl_err!("n6k-fusion does not write this relation"),
        }
    }
}

impl SubstraitProducer for Writer<'_> {
    fn register_function(&mut self, signature: String) -> u32 {
        self.0.register_function(signature)
    }

    fn register_type(&mut self, name: String) -> u32 {
        self.0.register_type(name)
    }

    fn get_extensions(self) -> Extensions {
        self.0.get_extensions()
    }

    fn handle_plan(&mut self, plan: &LogicalPlan) -> Result<Box<Rel>> {
        match plan {
            LogicalPlan::Distinct(Distinct::On(distinct)) => self.distinct_on(distinct),
            LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(cte)) => {
                self.multi([&cte.cte, &cte.continuation], extension::MaterializedCte { cte: cte.id.as_u64() }.any())
            }
            LogicalPlan::MaterializedCte(MaterializedCtePlan::Scan(scan)) => {
                let detail = Some(extension::CteRef { cte: scan.id.as_u64() }.any());
                Ok(rel(RelType::ExtensionLeaf(ExtensionLeafRel { common: None, detail })))
            }
            other => to_substrait_rel(self, other),
        }
    }

    fn handle_extension(&mut self, extension: &Extension) -> Result<Box<Rel>> {
        let node = extension.node.as_any();
        if let Some(series) = node.downcast_ref::<Series>() {
            return self.single(&series.input, series.says.any());
        }
        match node.downcast_ref::<Own>() {
            Some(own) => self.own(own),
            None => not_impl_err!("n6k-fusion does not write a {}", extension.node.name()),
        }
    }

    fn handle_literal(&mut self, value: &ScalarValue) -> Result<proto::Expression> {
        let text = match value {
            ScalarValue::Float32(Some(number)) if !number.is_finite() => number.to_string(),
            ScalarValue::Float64(Some(number)) if !number.is_finite() => number.to_string(),
            _ => return from_literal(self, value),
        };
        // JSON has no number for it.
        to_substrait_rex(self, &cast(lit(text), value.data_type()), &Arc::new(DFSchema::empty()))
    }

    fn push_outer_schema(&mut self, schema: DFSchemaRef) {
        self.0.push_outer_schema(schema);
    }

    fn pop_outer_schema(&mut self) {
        self.0.pop_outer_schema();
    }

    fn get_outer_schema(&self, steps_out: usize) -> Option<DFSchemaRef> {
        self.0.get_outer_schema(steps_out)
    }

    fn push_lambda_parameters(&mut self, parameters: Vec<FieldRef>) -> Result<()> {
        self.0.push_lambda_parameters(parameters)
    }

    fn pop_lambda_parameters(&mut self) -> Result<()> {
        self.0.pop_lambda_parameters()
    }

    fn lambda_variable(&self, name: &str) -> Result<(u32, i32)> {
        self.0.lambda_variable(name)
    }

    fn lambda_parameter_type(&self, name: &str) -> Result<proto::Type> {
        self.0.lambda_parameter_type(name)
    }
}
