//! DuckDB's functions that DataFusion lacks, for it to plan: it knows what each answers, and only a database runs one.

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, FieldRef, TimeUnit};
use datafusion::common::{exec_err, plan_datafusion_err};
use datafusion::error::Result;
use datafusion::execution::{FunctionRegistry, SessionState};
use datafusion::logical_expr::function::AccumulatorArgs;
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF,
    ScalarUDFImpl, Signature, Volatility,
};
use n6k_fusion_common::functions::{duckdb_only, duckdb_only_answers};
use n6k_fusion_common::types::Type;
use n6k_fusion_scan::quotient;

#[derive(Debug, PartialEq, Eq, Hash)]
struct Elsewhere {
    name: &'static str,
    signature: Signature,
}

impl Elsewhere {
    fn answers(&self, args: &[FieldRef]) -> Result<FieldRef> {
        let types = args.iter().map(|field| Type::try_from(field.as_ref()));
        let types = types.collect::<Result<Vec<_>, _>>().map_err(|e| plan_datafusion_err!("{e}"))?;
        let of = duckdb_only_answers(self.name, &types).ok_or_else(|| {
            let types = types.iter().map(Type::to_string).collect::<Vec<_>>().join(", ");
            plan_datafusion_err!("there is no function {}({types})", self.name)
        })?;
        Ok(Arc::new(of.field(self.name, true)))
    }
}

/// DuckDB's take a `TIMESTAMP`, which is of microseconds; DataFusion's constants are of nanoseconds.
fn coerced(types: &[DataType]) -> Vec<DataType> {
    let of = |of: &DataType| match of {
        DataType::Timestamp(_, None) => DataType::Timestamp(TimeUnit::Microsecond, None),
        of => of.clone(),
    };
    let mut types: Vec<DataType> = types.iter().map(of).collect();
    if let Some(moment) = types.iter().find(|of| matches!(of, DataType::Timestamp(..))).cloned() {
        types.iter_mut().filter(|of| **of == DataType::Date32).for_each(|of| *of = moment.clone());
    }
    types
}

impl ScalarUDFImpl for Elsewhere {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        exec_err!("{} is typed by the fields of its arguments", self.name)
    }

    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        Ok(coerced(types))
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        self.answers(args.arg_fields)
    }

    fn invoke_with_args(&self, _: ScalarFunctionArgs) -> Result<ColumnarValue> {
        exec_err!("{} runs only in a database", self.name)
    }
}

impl AggregateUDFImpl for Elsewhere {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        exec_err!("{} is typed by the fields of its arguments", self.name)
    }

    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        Ok(coerced(types))
    }

    fn return_field(&self, args: &[FieldRef]) -> Result<FieldRef> {
        self.answers(args)
    }

    fn accumulator(&self, _: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        exec_err!("{} runs only in a database", self.name)
    }
}

pub fn register(state: &mut SessionState) -> Result<()> {
    state.register_udf(Arc::new(quotient()))?;
    for (name, over_rows) in duckdb_only() {
        let own = Elsewhere { name, signature: Signature::user_defined(Volatility::Volatile) };
        if over_rows {
            state.register_udaf(Arc::new(AggregateUDF::new_from_impl(own)))?;
        } else {
            state.register_udf(Arc::new(ScalarUDF::new_from_impl(own)))?;
        }
    }
    Ok(())
}
