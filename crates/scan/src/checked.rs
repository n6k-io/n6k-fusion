//! Integer arithmetic that fails where it overflows, as a database's does: DataFusion's own wraps.

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, Datum};
use datafusion::arrow::compute::kernels::numeric::{add, mul, sub};
use datafusion::arrow::datatypes::DataType;
use datafusion::arrow::error::ArrowError;
use datafusion::common::DFSchema;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::error::Result;
use datafusion::logical_expr::{
    BinaryExpr, ColumnarValue, Expr, ExprSchemable, LogicalPlan, Operator, ScalarFunctionArgs, ScalarUDF,
    ScalarUDFImpl, Signature, Volatility,
};
use datafusion::optimizer::{OptimizerConfig, OptimizerRule};

type Kernel = fn(&dyn Datum, &dyn Datum) -> Result<ArrayRef, ArrowError>;

#[derive(Debug, PartialEq, Eq, Hash)]
struct Arithmetic {
    op: Operator,
    signature: Signature,
}

impl Arithmetic {
    fn kernel(&self) -> Kernel {
        match self.op {
            Operator::Plus => add,
            Operator::Minus => sub,
            _ => mul,
        }
    }
}

impl ScalarUDFImpl for Arithmetic {
    fn name(&self) -> &str {
        match self.op {
            Operator::Plus => "checked_add",
            Operator::Minus => "checked_subtract",
            _ => "checked_multiply",
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        Ok(types[0].clone())
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let sides: Vec<&dyn Array> = arrays.iter().map(AsRef::as_ref).collect();
        Ok(ColumnarValue::Array(self.kernel()(&sides[0], &sides[1])?))
    }
}

/// `expr` with its integer `+`, `-` and `*` failing on overflow.
pub fn with_overflow_errors(expr: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
    expr.transform_up(|e| {
        let Expr::BinaryExpr(BinaryExpr {
            left,
            op: op @ (Operator::Plus | Operator::Minus | Operator::Multiply),
            right,
        }) = &e
        else {
            return Ok(Transformed::no(e));
        };
        let (l, r) = (left.get_type(schema)?, right.get_type(schema)?);
        if !l.is_integer() || l != r {
            return Ok(Transformed::no(e));
        }
        let arithmetic = Arithmetic { op: *op, signature: Signature::any(2, Volatility::Immutable) };
        let function = Arc::new(ScalarUDF::new_from_impl(arithmetic));
        Ok(Transformed::yes(function.call(vec![left.as_ref().clone(), right.as_ref().clone()])))
    })
}

/// Last of a session's rules: what a database runs is its own by then, and has its own arithmetic.
#[derive(Debug)]
pub struct Checked;

impl OptimizerRule for Checked {
    fn name(&self) -> &str {
        "checked_arithmetic"
    }

    fn rewrite(&self, plan: LogicalPlan, _: &dyn OptimizerConfig) -> Result<Transformed<LogicalPlan>> {
        plan.transform_up_with_subqueries(|node| {
            let mut schema = DFSchema::empty();
            for input in node.inputs() {
                schema.merge(input.schema());
            }
            if let LogicalPlan::TableScan(scan) = &node {
                schema.merge(&scan.projected_schema);
            }
            let before = Arc::clone(node.schema());
            let named = node.map_expressions(|e| {
                let name = e.schema_name().to_string();
                let checked = with_overflow_errors(e, &schema)?;
                // Those above know it by its name.
                Ok(checked.update_data(|e| if e.schema_name().to_string() == name { e } else { e.alias(name) }))
            })?;
            debug_assert_eq!(before.fields().len(), named.data.schema().fields().len());
            named.map_data(|node| node.recompute_schema())
        })
    }
}
