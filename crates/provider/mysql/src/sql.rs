//! MySQL's SQL: what of it `n6k_fusion_sql` leaves to its `Dialect`. Each session has `ANSI_QUOTES`, so names are
//! quoted as elsewhere, and `NO_BACKSLASH_ESCAPES`.

use std::ops::ControlFlow;
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, TimeUnit};
use datafusion::common::metadata::FieldMetadata;
use datafusion::common::tree_node::{Transformed, TreeNodeRecursion};
use datafusion::common::{Column, ScalarValue};
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::{
    ColumnarValue, Expr, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility, lit,
};
use datafusion::sql::sqlparser::ast::{
    self, Expr as SqlExpr, FunctionArg, FunctionArgExpr, FunctionArguments, Value, ValueWithSpan,
};
use datafusion::sql::sqlparser::dialect::MySqlDialect as ParsedAs;
use datafusion::sql::sqlparser::parser::Parser;
use datafusion::sql::unparser::Unparser;
use datafusion::sql::unparser::dialect::{
    CharacterLengthStyle, DateFieldExtractStyle, Dialect as Unparsing, DistinctFromStyle, IntervalStyle, MySqlDialect,
};
use n6k_fusion_core::types::{Columns, Int, Type};
use n6k_fusion_sql::{Dialect, quoted, unsupported};

use crate::types::{self, Column as MyColumn};

pub struct My;

/// No column is named so: MySQL rows have no ids.
const NO_ROW_ID: &str = "n6k_no_row_id";

/// What `LIMIT` takes for all rows.
const ALL_ROWS: &str = "18446744073709551615";
const ALL: &str = " LIMIT 18446744073709551615";

/// Functions MySQL has under the name the unparser writes, which do there what they do in DataFusion.
const FUNCTIONS: &[&str] = &[
    "count",
    "sum",
    "avg",
    "min",
    "max",
    "abs",
    "lower",
    "upper",
    "coalesce",
    "nullif",
    "character_length",
    "row_number",
    "rank",
    "dense_rank",
];

/// MySQL's, but quoting names as `ANSI_QUOTES` has them.
struct Unparsed(MySqlDialect);

impl Unparsing for Unparsed {
    fn identifier_quote_style(&self, _: &str) -> Option<char> {
        Some('"')
    }

    fn supports_qualify(&self) -> bool {
        self.0.supports_qualify()
    }

    fn supports_nulls_first_in_sort(&self) -> bool {
        self.0.supports_nulls_first_in_sort()
    }

    fn interval_style(&self) -> IntervalStyle {
        self.0.interval_style()
    }

    fn utf8_cast_dtype(&self) -> ast::DataType {
        self.0.utf8_cast_dtype()
    }

    fn large_utf8_cast_dtype(&self) -> ast::DataType {
        self.0.large_utf8_cast_dtype()
    }

    fn date_field_extract_style(&self) -> DateFieldExtractStyle {
        self.0.date_field_extract_style()
    }

    fn distinct_from_style(&self) -> DistinctFromStyle {
        self.0.distinct_from_style()
    }

    fn character_length_style(&self) -> CharacterLengthStyle {
        self.0.character_length_style()
    }

    fn int64_cast_dtype(&self) -> ast::DataType {
        self.0.int64_cast_dtype()
    }

    fn int32_cast_dtype(&self) -> ast::DataType {
        self.0.int32_cast_dtype()
    }

    fn int8_cast_dtype(&self) -> ast::DataType {
        self.0.int8_cast_dtype()
    }

    fn timestamp_cast_dtype(&self, unit: &TimeUnit, tz: &Option<Arc<str>>) -> ast::DataType {
        self.0.timestamp_cast_dtype(unit, tz)
    }

    fn requires_derived_table_alias(&self) -> bool {
        self.0.requires_derived_table_alias()
    }

    fn scalar_function_to_sql_overrides(
        &self,
        unparser: &Unparser,
        name: &str,
        args: &[Expr],
    ) -> Result<Option<SqlExpr>> {
        self.0.scalar_function_to_sql_overrides(unparser, name, args)
    }
}

static UNPARSER: Unparsed = Unparsed(MySqlDialect {});

/// What MySQL's `CAST` calls `of`.
fn cast_name(of: &Type) -> Option<String> {
    Some(match of {
        Type::Text => "CHAR".to_owned(),
        Type::Int(Int::I8 | Int::I16 | Int::I32 | Int::I64) => "SIGNED".to_owned(),
        Type::Int(Int::U8 | Int::U16 | Int::U32 | Int::U64) => "UNSIGNED".to_owned(),
        Type::Float(_) => "DOUBLE".to_owned(),
        Type::Decimal(_) => of.to_string(),
        Type::Date => "DATE".to_owned(),
        Type::Timestamp(_) | Type::TimestampTz => "DATETIME(6)".to_owned(),
        _ => return None,
    })
}

impl Dialect for My {
    type Column = MyColumn;
    const NAME: &'static str = "mysql";
    const ROW_ID_STAND_IN: &'static str = NO_ROW_ID;
    const FULL_JOIN: bool = false;

    fn unparser() -> &'static dyn Unparsing {
        &UNPARSER
    }

    fn parser() -> &'static dyn datafusion::sql::sqlparser::dialect::Dialect {
        &ParsedAs {}
    }

    fn served(columns: &[MyColumn]) -> Columns {
        types::served(columns)
    }

    fn has(of: &Type) -> bool {
        matches!(
            of,
            Type::Boolean
                | Type::Int(_)
                | Type::Float(_)
                | Type::Decimal(_)
                | Type::Text
                | Type::Binary
                | Type::Date
                | Type::Timestamp(_)
                | Type::TimestampTz
                | Type::Json
        )
    }

    fn null_or_empty(column: &str) -> String {
        format!("(CASE WHEN {column} IS NULL THEN NULL ELSE '' END)")
    }

    fn served_column(table: &str, column: &MyColumn) -> String {
        let read = format!("\"{table}\".{}", quoted(&column.name));
        if column.is_supported { read } else { Self::null_or_empty(&read) }
    }

    fn assigned(value: &str, column: &MyColumn) -> String {
        match cast_name(&column.data_type) {
            Some(name) => format!("CAST({value} AS {name})"),
            None => value.to_owned(),
        }
    }

    fn narrowed(table: &str, column: &str) -> String {
        format!("\"{table}\".{}", quoted(column))
    }

    fn row_id(_name: &str) -> String {
        "NULL".to_owned()
    }

    fn cast(input: &Expr, to: &Type, _raw: Option<&Column>) -> Result<Transformed<Expr>> {
        let Some(name) = cast_name(to) else {
            return unsupported::<Self, _>(format!("a cast to {to}"));
        };
        let call = ScalarUDF::new_from_impl(MyCast::new()).call(vec![input.clone(), lit(name)]);
        Ok(Transformed::new(call, true, TreeNodeRecursion::Jump))
    }

    /// A number or a text as it is; another, the text a client says it by, cast.
    fn literal(value: ScalarValue, metadata: Option<FieldMetadata>) -> Result<Transformed<Expr>> {
        let field = Field::new("", value.data_type(), true);
        let field = match &metadata {
            Some(metadata) => field.with_metadata(metadata.to_hashmap()),
            None => field,
        };
        let of = Type::try_from(&field).ok();
        if let Some(Type::Boolean | Type::Int(_) | Type::Float(_) | Type::Decimal(_) | Type::Text) = &of {
            return Ok(Transformed::no(Expr::Literal(value, metadata)));
        }
        let cast = of.and_then(|of| Some((of.write_constant(&value.to_array().ok()?)?, cast_name(&of)?)));
        match cast {
            Some((text, name)) => {
                // The session's time zone is UTC.
                let text = text.trim_end_matches('Z').to_owned();
                let call = ScalarUDF::new_from_impl(MyCast::new()).call(vec![lit(text), lit(name)]);
                Ok(Transformed::new(call, true, TreeNodeRecursion::Jump))
            }
            None => unsupported::<Self, _>(format!("the value {value}")),
        }
    }

    fn quote_value(value: &mut ValueWithSpan) -> ControlFlow<String> {
        match &value.value {
            Value::SingleQuotedString(_) | Value::Number(..) | Value::Boolean(_) | Value::Null => {
                ControlFlow::Continue(())
            }
            other => ControlFlow::Break(format!("n6k-fusion does not send the literal {other:?} to mysql")),
        }
    }

    fn rewritten(expr: &SqlExpr) -> Option<Result<SqlExpr, String>> {
        match expr {
            SqlExpr::Value(ValueWithSpan { value: Value::SingleQuotedString(text), .. }) => hexed(text).map(Ok),
            SqlExpr::Function(function) if function.name.to_string() == MY_CAST => Some(my_cast(expr)),
            SqlExpr::Function(function) => {
                let name = function.name.to_string().to_lowercase();
                (!FUNCTIONS.contains(&name.as_str())).then(|| Err(format!("mysql may not have the function {name}")))
            }
            _ => None,
        }
    }

    fn limit(fetch: Option<usize>, skip: usize) -> String {
        match (fetch, skip) {
            (None, 0) => String::new(),
            (Some(fetch), 0) => format!(" LIMIT {fetch}"),
            (Some(fetch), skip) => format!(" LIMIT {fetch} OFFSET {skip}"),
            (None, skip) => format!(" LIMIT {ALL_ROWS} OFFSET {skip}"),
        }
    }

    /// MySQL merges a derived table into what reads it unless it has a `LIMIT`.
    fn fence() -> &'static str {
        ALL
    }

    fn sort_key(expr: &str, asc: bool, nulls_first: bool) -> String {
        let (nulls, direction) = (if nulls_first { "DESC" } else { "ASC" }, if asc { "ASC" } else { "DESC" });
        format!("({expr} IS NULL) {nulls}, {expr} {direction}")
    }
}

/// A text holding a quote or a backslash, which sqlparser may not escape, as its UTF-8 in hex.
fn hexed(text: &str) -> Option<SqlExpr> {
    if !text.contains(['\'', '\\']) {
        return None;
    }
    let hex: String = text.bytes().map(|b| format!("{b:02X}")).collect();
    let value = SqlExpr::Value(Value::HexStringLiteral(hex).into());
    Some(SqlExpr::Prefixed { prefix: ast::Ident::new("_utf8mb4"), value: Box::new(value) })
}

/// `CAST(value AS name)`, by MySQL's name for the type: the call is rewritten by `Dialect::rewritten`.
#[derive(Debug, PartialEq, Eq, Hash)]
struct MyCast {
    signature: Signature,
}

const MY_CAST: &str = "n6k_my_cast";

impl MyCast {
    fn new() -> Self {
        Self { signature: Signature::any(2, Volatility::Immutable) }
    }
}

impl ScalarUDFImpl for MyCast {
    fn name(&self) -> &str {
        MY_CAST
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Null)
    }

    fn invoke_with_args(&self, _: ScalarFunctionArgs) -> Result<ColumnarValue> {
        Err(DataFusionError::NotImplemented("running a mysql cast".to_owned()))
    }
}

fn my_cast(call: &SqlExpr) -> Result<SqlExpr, String> {
    let SqlExpr::Function(function) = call else {
        return Err(format!("{call} is not a cast"));
    };
    let FunctionArguments::List(list) = &function.args else {
        return Err(format!("{call} has no arguments"));
    };
    let args: Vec<&SqlExpr> = (list.args.iter())
        .filter_map(|arg| match arg {
            FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => Some(e),
            _ => None,
        })
        .collect();
    let [value, SqlExpr::Value(ValueWithSpan { value: Value::SingleQuotedString(name), .. })] = &args[..] else {
        return Err(format!("{call} is not a cast"));
    };
    let parsed =
        Parser::new(&ParsedAs {}).try_with_sql(&format!("CAST(NULL AS {name})")).and_then(|mut p| p.parse_expr());
    match parsed {
        Ok(SqlExpr::Cast { kind, data_type, format, .. }) => {
            Ok(SqlExpr::Cast { kind, expr: Box::new((*value).clone()), data_type, format })
        }
        Ok(other) => Err(format!("{other} is not a cast")),
        Err(e) => Err(e.to_string()),
    }
}
