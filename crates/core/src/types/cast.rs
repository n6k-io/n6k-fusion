use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::error::Result;
use datafusion::logical_expr::{
    ColumnarValue, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};

use super::definition::strict;
use super::{Type, TypeError};

/// Changes no value, but that a `DOUBLE` as a `FLOAT`, and a text as either, is the nearest there is.
#[derive(Clone, Debug)]
pub struct Cast {
    from: Type,
    to: Type,
}

impl Cast {
    pub fn new(from: &Type, to: &Type) -> Result<Self, TypeError> {
        if castable(from, to) {
            Ok(Self { from: from.clone(), to: to.clone() })
        } else {
            Err(TypeError::NoCast { from: from.clone(), to: to.clone() })
        }
    }

    /// `values` are of the type it is from, in any layout `Type::try_from` takes for it.
    pub fn apply(&self, values: &ArrayRef) -> Result<ArrayRef, TypeError> {
        converted(&self.from, &self.to, values).ok_or_else(|| TypeError::DoesNotFit(self.to.clone()))
    }
}

impl Type {
    /// `values`, of type `from`, as this.
    pub fn fit_from(&self, from: &Type, values: &ArrayRef) -> Result<ArrayRef, TypeError> {
        Cast::new(from, self)?.apply(values)
    }

    /// `values` as this, or an error if that would change one.
    /// Values held as this holds its own are taken for it: their Arrow type alone may not say what they are.
    pub fn fit(&self, values: &ArrayRef) -> Result<ArrayRef, TypeError> {
        if *values.data_type() == self.storage() {
            return Ok(Arc::clone(values));
        }
        self.fit_of(&Field::new("", values.data_type().clone(), true), values)
    }

    /// `fit`, of values whose field may say more than how they are held.
    pub fn fit_of(&self, field: &Field, values: &ArrayRef) -> Result<ArrayRef, TypeError> {
        Cast::new(&Type::try_from(field)?, self)?.apply(values)
    }

    /// Whether a constant of type `of` may be taken for one of this, where the two are compared.
    pub fn takes_constant(&self, of: &Type) -> bool {
        self == of || self.definition().takes_constant(of)
    }
}

/// `Cast` in a plan, where Arrow's would cast the values that hold a labelled type as if they were it.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Call {
    from: Type,
    to: Type,
    signature: Signature,
}

/// A call of `Cast` from `from` to `to` on `expr`.
pub(super) fn call(from: &Type, to: &Type, expr: Expr) -> Expr {
    let made = Call { from: from.clone(), to: to.clone(), signature: Signature::any(1, Volatility::Immutable) };
    ScalarUDF::new_from_impl(made).call(vec![expr])
}

/// What `expr` casts, from and to which type, if it is a call of `Cast`.
pub fn cast_call(expr: &Expr) -> Option<(&Expr, &Type, &Type)> {
    let Expr::ScalarFunction(function) = expr else {
        return None;
    };
    let made = function.func.inner().downcast_ref::<Call>()?;
    Some((function.args.first()?, &made.from, &made.to))
}

impl ScalarUDFImpl for Call {
    fn name(&self) -> &str {
        "n6k_cast"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(self.to.storage())
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        Ok(Arc::new(self.to.field(self.name(), args.arg_fields[0].is_nullable())))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let values = ColumnarValue::values_to_arrays(&args.args)?.remove(0);
        Ok(ColumnarValue::Array(self.to.fit_from(&self.from, &values)?))
    }
}

pub(super) fn castable(from: &Type, to: &Type) -> bool {
    from == to || *from == Type::Null || to.definition().takes(from)
}

/// `None` if a value does not fit.
pub(super) fn converted(from: &Type, to: &Type, values: &ArrayRef) -> Option<ArrayRef> {
    // A labelled type's values are held as another's, which are not all of it.
    if *values.data_type() == to.storage() && (from == to || !to.is_labelled()) {
        return Some(Arc::clone(values));
    }
    match values.data_type() {
        DataType::Dictionary(_, held) => return converted(from, to, &strict(values, held)?),
        DataType::RunEndEncoded(_, held) => return converted(from, to, &strict(values, held.data_type())?),
        _ => {}
    }
    if *from == Type::Null {
        return strict(values, &to.storage());
    }
    let plain = from.definition().plain(values)?;
    if from == to && *plain.data_type() == to.storage() {
        return Some(plain);
    }
    to.definition().fitted(from, &plain)
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{
        AsArray, BinaryArray, BooleanArray, Date32Array, Decimal128Array, DictionaryArray, FixedSizeBinaryArray,
        Float32Array, Float64Array, Int8Array, Int32Array, Int64Array, LargeListArray, ListArray, NullArray,
        StringArray, StructArray, Time64NanosecondArray, TimestampMicrosecondArray, TimestampNanosecondArray,
        TimestampSecondArray,
    };
    use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer};
    use datafusion::arrow::datatypes::{Float64Type, Int8Type, Int64Type};

    use super::*;

    fn cast(values: impl Array + 'static, to: &str) -> Result<ArrayRef, TypeError> {
        let values: ArrayRef = Arc::new(values);
        let from = Type::try_from(&Field::new("c", values.data_type().clone(), true))?;
        Cast::new(&from, &to.parse()?)?.apply(&values)
    }

    #[track_caller]
    fn fits(values: impl Array + 'static, to: &str, expected: impl Array + 'static) {
        assert_eq!(cast(values, to).unwrap().as_ref(), &expected as &dyn Array);
    }

    #[track_caller]
    fn does_not_fit(values: impl Array + 'static, to: &str) {
        assert_eq!(cast(values, to).unwrap_err(), TypeError::DoesNotFit(to.parse().unwrap()));
    }

    fn text(value: &str) -> StringArray {
        StringArray::from(vec![Some(value), None])
    }

    fn decimals(values: Vec<Option<i128>>, precision: u8, scale: i8) -> Decimal128Array {
        Decimal128Array::from(values).with_precision_and_scale(precision, scale).unwrap()
    }

    #[test]
    fn numbers() {
        fits(Int64Array::from(vec![Some(127), None]), "TINYINT", Int8Array::from(vec![Some(127), None]));
        does_not_fit(Int64Array::from(vec![128]), "TINYINT");
        does_not_fit(Int64Array::from(vec![-1]), "UBIGINT");
        fits(Float64Array::from(vec![2.0]), "BIGINT", Int64Array::from(vec![2]));
        does_not_fit(Float64Array::from(vec![1.5]), "BIGINT");
        fits(Int64Array::from(vec![1 << 53]), "DOUBLE", Float64Array::from(vec![9007199254740992.0]));
        does_not_fit(Int64Array::from(vec![(1 << 53) + 1]), "DOUBLE");
        does_not_fit(Int64Array::from(vec![i64::MAX]), "DOUBLE");
        fits(decimals(vec![Some(150), None], 5, 2), "DECIMAL(5,1)", decimals(vec![Some(15), None], 5, 1));
        does_not_fit(decimals(vec![Some(125)], 5, 2), "DECIMAL(5,1)");
        does_not_fit(decimals(vec![Some(12345)], 5, 0), "DECIMAL(4,0)");
    }

    #[test]
    fn floats_are_the_nearest_but_stay_finite() {
        fits(Float64Array::from(vec![Some(0.1), None]), "FLOAT", Float32Array::from(vec![Some(0.1), None]));
        fits(Float64Array::from(vec![f64::INFINITY]), "FLOAT", Float32Array::from(vec![f32::INFINITY]));
        does_not_fit(Float64Array::from(vec![1e300]), "FLOAT");
        fits(text("0.1"), "DOUBLE", Float64Array::from(vec![Some(0.1), None]));
        fits(text("-inf"), "DOUBLE", Float64Array::from(vec![Some(f64::NEG_INFINITY), None]));
        does_not_fit(text("1e999"), "DOUBLE");
    }

    #[test]
    fn moments() {
        let micros = |value| TimestampMicrosecondArray::from(vec![Some(value), None]);
        fits(TimestampNanosecondArray::from(vec![Some(1000), None]), "TIMESTAMP", micros(1));
        does_not_fit(TimestampNanosecondArray::from(vec![1]), "TIMESTAMP");
        does_not_fit(micros(1), "TIMESTAMP_S");
        // The year 3000.
        does_not_fit(TimestampSecondArray::from(vec![32_503_680_000]), "TIMESTAMP_NS");
        does_not_fit(Date32Array::from(vec![376_200]), "TIMESTAMP_NS");
        does_not_fit(Time64NanosecondArray::from(vec![1]), "TIME");
        fits(micros(86_400_000_000), "DATE", Date32Array::from(vec![Some(1), None]));
        does_not_fit(micros(1), "DATE");
        let zoned = TimestampNanosecondArray::from(vec![1000]).with_timezone("America/New_York");
        fits(zoned, "TIMESTAMPTZ", TimestampMicrosecondArray::from(vec![1]).with_timezone("UTC"));
        does_not_fit(TimestampNanosecondArray::from(vec![1]).with_timezone("UTC"), "TIMESTAMPTZ");
        let midnight_there = TimestampMicrosecondArray::from(vec![5 * 3_600_000_000]).with_timezone("America/New_York");
        does_not_fit(midnight_there, "DATE");
    }

    #[test]
    fn texts() {
        fits(text("12"), "BIGINT", Int64Array::from(vec![Some(12), None]));
        does_not_fit(text("1.5"), "BIGINT");
        does_not_fit(text("x"), "BIGINT");
        fits(text("1.500"), "DECIMAL(5,2)", decimals(vec![Some(150), None], 5, 2));
        does_not_fit(text("1.005"), "DECIMAL(5,2)");
        let micros = |value| TimestampMicrosecondArray::from(vec![Some(value), None]);
        fits(text("1970-01-01 00:00:00.000001000"), "TIMESTAMP", micros(1));
        does_not_fit(text("1970-01-01 00:00:00.000001001"), "TIMESTAMP");
        fits(text("3000-01-01"), "TIMESTAMP", micros(32_503_680_000_000_000));
        does_not_fit(text("1970-01-01T00:00:00+02:00"), "TIMESTAMP");
        fits(text("1970-01-01T02:00:00+02:00"), "TIMESTAMPTZ", micros(0).with_timezone("UTC"));
        does_not_fit(text("1970-01-01T00:00:00.0000001Z"), "TIMESTAMPTZ");
        does_not_fit(text("00:00:00.0000001"), "TIME");
        fits(text("1970-01-02"), "DATE", Date32Array::from(vec![Some(1), None]));
        does_not_fit(text("1970-01-02 03:04:05"), "DATE");
    }

    #[test]
    fn layouts() {
        let dictionary: DictionaryArray<Int8Type> = vec![Some("a"), None, Some("a")].into_iter().collect();
        fits(dictionary, "VARCHAR", StringArray::from(vec![Some("a"), None, Some("a")]));
        let fixed = FixedSizeBinaryArray::try_from_iter([b"ab", b"cd"].into_iter()).unwrap();
        fits(fixed, "BLOB", BinaryArray::from(vec![&b"ab"[..], b"cd"]));
        let bool8: ArrayRef = Arc::new(Int8Array::from(vec![Some(0), Some(2), None]));
        let made = Cast::new(&Type::Boolean, &Type::Boolean).unwrap().apply(&bool8).unwrap();
        assert_eq!(made.as_ref(), &BooleanArray::from(vec![Some(false), Some(true), None]) as &dyn Array);
    }

    #[test]
    fn lists() {
        let list = |items: Vec<Option<Vec<Option<i64>>>>| ListArray::from_iter_primitive::<Int64Type, _, _>(items);
        let made = cast(list(vec![Some(vec![Some(1), None]), None, Some(vec![])]), "INTEGER[]").unwrap();
        assert_eq!(*made.data_type(), "INTEGER[]".parse::<Type>().unwrap().storage());
        let made = made.as_list::<i32>();
        assert_eq!(made.value(0).as_ref(), &Int32Array::from(vec![Some(1), None]) as &dyn Array);
        assert!(made.is_null(1) && made.value(2).is_empty());
        does_not_fit(list(vec![Some(vec![Some(1 << 40)])]), "INTEGER[]");
        let floats = ListArray::from_iter_primitive::<Float64Type, _, _>(vec![Some(vec![Some(0.1)])]);
        assert!(cast(floats, "FLOAT[]").is_ok());
        let large = LargeListArray::from_iter_primitive::<Int64Type, _, _>(vec![Some(vec![Some(1)])]);
        assert_eq!(cast(large, "BIGINT[]").unwrap().as_ref(), &list(vec![Some(vec![Some(1)])]) as &dyn Array);
    }

    #[test]
    fn items_of_no_row_need_not_fit() {
        let item = Arc::new(Field::new("item", DataType::Int64, true));
        let items = Arc::new(Int64Array::from(vec![1 << 40, 1, 1 << 40]));
        let nulls = NullBuffer::from(vec![false, true, true]);
        let lists = ListArray::new(item, OffsetBuffer::from_lengths([1, 1, 1]), items, Some(nulls));
        let made = cast(lists.slice(0, 2), "INTEGER[]").unwrap();
        assert_eq!(made.as_list::<i32>().value(1).as_ref(), &Int32Array::from(vec![1]) as &dyn Array);
    }

    #[test]
    fn structs() {
        let there = NullBuffer::from(vec![true, false, true]);
        let of = |values: ArrayRef, nullable| {
            let fields = vec![Field::new("a", values.data_type().clone(), nullable)].into();
            StructArray::new(fields, vec![values], Some(there.clone()))
        };
        let given = of(Arc::new(Int64Array::from(vec![1, 1 << 40, 3])), false);
        let made = of(Arc::new(Int32Array::from(vec![Some(1), None, Some(3)])), true);
        fits(given.clone(), "STRUCT(a INTEGER)", made.clone());
        fits(given.slice(1, 2), "STRUCT(a INTEGER)", made.slice(1, 2));
        does_not_fit(of(Arc::new(Int64Array::from(vec![1 << 40, 1, 1])), true), "STRUCT(a INTEGER)");
    }

    #[test]
    fn nulls_are_of_every_type() {
        fits(NullArray::new(2), "INTEGER", Int32Array::from(vec![None, None]));
        fits(NullArray::new(2), "\"NULL\"", NullArray::new(2));
        let nulls: ArrayRef = Arc::new(NullArray::new(2));
        let item = Arc::new(Field::new("item", DataType::Null, true));
        let lists = ListArray::new(item, OffsetBuffer::from_lengths([2, 0]), Arc::clone(&nulls), None);
        let expected = ListArray::from_iter_primitive::<Int64Type, _, _>(vec![Some(vec![None, None]), Some(vec![])]);
        fits(lists, "BIGINT[]", expected);
        let there = NullBuffer::from(vec![true, false]);
        let of = |values: ArrayRef| {
            let fields = vec![Field::new("a", values.data_type().clone(), true)].into();
            StructArray::new(fields, vec![values], Some(there.clone()))
        };
        fits(of(nulls), "STRUCT(a INTEGER)", of(Arc::new(Int32Array::from(vec![None, None]))));
    }

    #[test]
    fn types_that_do_not_cast() {
        for (from, to) in [
            ("BIGINT", "\"NULL\""),
            ("VARCHAR", "\"NULL\""),
            ("STRUCT(a BIGINT)", "STRUCT(b BIGINT)"),
            ("STRUCT(a BIGINT)", "STRUCT(a BIGINT, b BIGINT)"),
            ("STRUCT(a BIGINT)", "VARCHAR"),
            ("BIGINT", "STRUCT(a BIGINT)"),
            ("TIMESTAMPTZ", "TIMESTAMP"),
            ("BIGINT", "BIGINT[]"),
            ("VARCHAR", "VARCHAR[]"),
            ("TIMESTAMPTZ[]", "TIMESTAMP[]"),
            ("DATE", "BOOLEAN"),
        ] {
            let (from, to): (Type, Type) = (from.parse().unwrap(), to.parse().unwrap());
            assert_eq!(Cast::new(&from, &to).unwrap_err(), TypeError::NoCast { from, to });
        }
    }
}
