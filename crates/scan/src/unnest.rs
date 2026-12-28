//! `unnest(list)`, which a plan calls among the expressions of a projection.

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, FieldRef};
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{Column, NullHandling, UnnestOptions, exec_err, not_impl_err, plan_err};
use datafusion::error::Result;
use datafusion::logical_expr::{
    ColumnarValue, Expr, LogicalPlan, LogicalPlanBuilder, Projection, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF,
    ScalarUDFImpl, Signature, Volatility,
};

pub const NAME: &str = "unnest";

/// Only what a plan is written and read with: `rows` puts what runs in its place.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Call(Signature);

fn item(of: &DataType) -> Result<&FieldRef> {
    match of {
        DataType::List(item) | DataType::LargeList(item) | DataType::FixedSizeList(item, _) => Ok(item),
        other => plan_err!("unnest takes a list, not {other}"),
    }
}

impl ScalarUDFImpl for Call {
    fn name(&self) -> &'static str {
        NAME
    }

    fn signature(&self) -> &Signature {
        &self.0
    }

    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        Ok(item(&types[0])?.data_type().clone())
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let item = item(args.arg_fields[0].data_type())?;
        Ok(Arc::new(item.as_ref().clone().with_name(NAME).with_nullable(true)))
    }

    fn invoke_with_args(&self, _: ScalarFunctionArgs) -> Result<ColumnarValue> {
        exec_err!("unnest gives rows, not a value")
    }
}

pub fn unnest() -> ScalarUDF {
    ScalarUDF::new_from_impl(Call(Signature::any(1, Volatility::Volatile)))
}

/// `plan` with the rows of the lists it unnests, if it is a projection that calls `unnest`.
pub fn rows(plan: LogicalPlan) -> Result<LogicalPlan> {
    let LogicalPlan::Projection(projection) = plan else { return Ok(plan) };
    let mut lists = Vec::new();
    let mut exprs = Vec::new();
    for expr in &projection.expr {
        let name = expr.schema_name().to_string();
        let placed = expr.clone().transform_down(|expr| match expr {
            Expr::ScalarFunction(mut call) if call.name() == NAME => {
                let column = format!("n6k unnested {}", lists.len());
                lists.push(call.args.remove(0).alias(&column));
                Ok(Transformed::yes(Expr::Column(Column::from_name(column))))
            }
            other => Ok(Transformed::no(other)),
        })?;
        exprs.push(if placed.transformed { placed.data.alias(name) } else { placed.data });
    }
    if lists.is_empty() {
        return Ok(LogicalPlan::Projection(projection));
    }
    let calls = |expr: &Expr| Ok(matches!(expr, Expr::ScalarFunction(call) if call.name() == NAME));
    for list in &lists {
        if list.exists(calls)? {
            return not_impl_err!("n6k-fusion does not serve an unnest of an unnest");
        }
    }
    let columns = (0..lists.len()).map(|at| Column::from_name(format!("n6k unnested {at}"))).collect();
    let given = projection.input.schema().columns().into_iter().map(Expr::Column).chain(lists);
    let given = Projection::try_new(given.collect(), projection.input)?;
    // As DuckDB's, a row whose lists are all NULL or empty gives none.
    let options = UnnestOptions::new().with_null_handling(NullHandling::Drop);
    LogicalPlanBuilder::from(LogicalPlan::Projection(given))
        .unnest_columns_with_options(columns, options)?
        .project(exprs)?
        .build()
}
