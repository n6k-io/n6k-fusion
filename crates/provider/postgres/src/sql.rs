//! Postgres's SQL: what of it `n6k_fusion_sql` leaves to its `Dialect`.

use std::ops::ControlFlow;

use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::metadata::FieldMetadata;
use datafusion::common::tree_node::{Transformed, TreeNodeRecursion};
use datafusion::common::{Column, ScalarValue};
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::{
    Cast, ColumnarValue, Expr, LogicalPlan, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility, lit,
};
use datafusion::sql::sqlparser::ast::{
    Expr as SqlExpr, FunctionArg, FunctionArgExpr, FunctionArguments, Value, ValueWithSpan,
};
use datafusion::sql::sqlparser::dialect::PostgreSqlDialect as ParsedAs;
use datafusion::sql::sqlparser::parser::Parser;
use datafusion::sql::unparser::dialect::PostgreSqlDialect;
use n6k_fusion_core::types::{Columns, Float, Int, Type};
use n6k_fusion_sql::{Dialect, Served, unsupported};

use crate::types::{self, Column as PgColumn, Constant, Tables};

pub use n6k_fusion_sql::{Relation, quoted};

pub struct Postgres;

pub type Scope<'a> = n6k_fusion_sql::Scope<'a, Postgres>;

/// Rows come back in the plan's column order, named `c0, c1, …`.
pub fn to_sql(plan: &LogicalPlan, tables: &Tables) -> Result<String> {
    n6k_fusion_sql::to_sql::<Postgres>(plan, tables)
}

pub fn relation(plan: &LogicalPlan, tables: &Tables) -> Result<Relation> {
    n6k_fusion_sql::relation::<Postgres>(plan, tables)
}

impl Served for PgColumn {
    fn name(&self) -> &str {
        &self.name
    }

    fn data_type(&self) -> &Type {
        &self.data_type
    }

    fn is_supported(&self) -> bool {
        self.is_supported
    }

    fn is_cast(&self) -> bool {
        self.cast.is_some()
    }

    fn narrows(&self) -> bool {
        self.narrows
    }
}

/// Stands for `row_id` until an expression has been rendered: no expression names a `ctid` otherwise, since a table
/// cannot have a column of that name.
const CTID: &str = "ctid";

impl Dialect for Postgres {
    type Column = PgColumn;
    const NAME: &'static str = "postgres";
    const ROW_ID_STAND_IN: &'static str = CTID;

    fn unparser() -> &'static dyn datafusion::sql::unparser::dialect::Dialect {
        &PostgreSqlDialect {}
    }

    fn parser() -> &'static dyn datafusion::sql::sqlparser::dialect::Dialect {
        &ParsedAs {}
    }

    fn served(columns: &[PgColumn]) -> Columns {
        types::served(columns)
    }

    fn has(of: &Type) -> bool {
        types::has(of)
    }

    /// Those it was handed before fusion ran calls of its own: answered alike, `upper` and `lower` but for
    /// docs/differences.md.
    fn has_function(name: &str, args: &[Type]) -> bool {
        let floats = [Type::Float(Float::F64), Type::Float(Float::F32)];
        let integers = [Type::Int(Int::I64), Type::Int(Int::I32), Type::Int(Int::I16), Type::Int(Int::I8)];
        let same = |of: &[Type]| matches!(args, [x, y] if x == y && of.contains(x));
        let one = |of: &[Type]| matches!(args, [x] if of.contains(x));
        match name {
            "+" | "-" | "*" => same(&floats) || same(&integers),
            "/" => same(&floats),
            "~~" => args == [Type::Text, Type::Text],
            "count" => args.len() == 1,
            "sum" => one(&floats) || matches!(args, [Type::Decimal(_)]),
            "avg" => one(&floats),
            "min" | "max" => one(&floats) || one(&integers) || one(&[Type::Text, Type::Date]),
            "upper" | "lower" => args == [Type::Text],
            _ => false,
        }
    }

    fn null_or_empty(column: &str) -> String {
        format!("(CASE WHEN {column} IS NULL THEN NULL ELSE ''::text END)")
    }

    /// A column as it is served: through its cast.
    fn served_column(table: &str, column: &PgColumn) -> String {
        if column.narrows {
            return exact_double(table, &column.name);
        }
        if !column.is_supported {
            return Self::null_or_empty(&format!("\"{table}\".{}", quoted(&column.name)));
        }
        let cast = column.cast.map(|cast| format!("::{cast}")).unwrap_or_default();
        format!("\"{table}\".{}{cast}", quoted(&column.name))
    }

    fn assigned(value: &str, column: &PgColumn) -> String {
        format!("{value}::{}", column.assigned_as())
    }

    fn narrowed(table: &str, column: &str) -> String {
        exact_double(table, column)
    }

    /// Where the row called `name` lies: its block, then its place there.
    fn row_id(name: &str) -> String {
        let at = |i: usize| format!("((\"{name}\".ctid::text::point)[{i}])::bigint");
        format!("({} * 65536 + {})", at(0), at(1))
    }

    /// Postgres writes each of its types as text as a client does, and casts a column of a type that is not supported
    /// from its own type.
    fn cast(input: &Expr, to: &Type, raw: Option<&Column>) -> Result<Transformed<Expr>> {
        if *to == Type::Text {
            return Ok(Transformed::yes(Expr::Cast(Cast::new(Box::new(input.clone()), DataType::Utf8))));
        }
        match raw {
            Some(raw) if types::has(to) => {
                let name = types::sent_as(to).map_err(|e| DataFusionError::Plan(e.to_string()))?;
                let call = ScalarUDF::new_from_impl(PgCast::new()).call(vec![Expr::Column(raw.clone()), lit(name)]);
                Ok(Transformed::new(call, true, TreeNodeRecursion::Jump))
            }
            _ => unsupported::<Self, _>(format!("a cast to {to}")),
        }
    }

    fn literal(value: ScalarValue, metadata: Option<FieldMetadata>) -> Result<Transformed<Expr>> {
        literal(value, metadata)
    }

    fn quote_value(value: &mut ValueWithSpan) -> ControlFlow<String> {
        match &mut value.value {
            // `E'…'` is rendered with every quote and backslash escaped.
            Value::SingleQuotedString(s) => {
                if s.contains(['\'', '\\']) {
                    value.value = Value::EscapedStringLiteral(std::mem::take(s));
                }
                ControlFlow::Continue(())
            }
            Value::EscapedStringLiteral(_) | Value::Number(..) | Value::Boolean(_) | Value::Null => {
                ControlFlow::Continue(())
            }
            other => ControlFlow::Break(format!("n6k-fusion does not send the literal {other:?} to postgres")),
        }
    }

    fn rewritten(expr: &SqlExpr) -> Option<Result<SqlExpr, String>> {
        pg_cast(expr)
    }
}

/// A numeric as a double, or an error naming its column if digits would be lost. Postgres raises one only from a failing
/// cast; `left` makes that depend on the row, or it would fail when planned.
fn exact_double(table: &str, column: &str) -> String {
    let x = format!("\"{table}\".{}", quoted(column));
    let said = format!("column \"{column}\": more digits than the DOUBLE it is served as can hold");
    let said = said.replace('\\', "\\\\").replace('\'', "\\'");
    format!(
        "(CASE WHEN {x}::double precision::text::numeric <> {x} \
         THEN (E'{said}' || left({x}::text, 0))::double precision ELSE {x}::double precision END)"
    )
}

/// `CAST(value AS name)`, for a Postgres type the unparser has no name for: the call is rewritten in `Quote`.
#[derive(Debug, PartialEq, Eq, Hash)]
struct PgCast {
    signature: Signature,
}

const PG_CAST: &str = "n6k_pg_cast";

impl PgCast {
    fn new() -> Self {
        Self { signature: Signature::any(2, Volatility::Immutable) }
    }
}

impl ScalarUDFImpl for PgCast {
    fn name(&self) -> &str {
        PG_CAST
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Null)
    }

    fn invoke_with_args(&self, _: ScalarFunctionArgs) -> Result<ColumnarValue> {
        unsupported::<Postgres, _>("running a postgres cast")
    }
}

/// The `CAST` a `PgCast` call stands for.
fn pg_cast(call: &SqlExpr) -> Option<Result<SqlExpr, String>> {
    let SqlExpr::Function(function) = call else {
        return None;
    };
    if function.name.to_string() != PG_CAST {
        return None;
    }
    let FunctionArguments::List(list) = &function.args else {
        return Some(Err(format!("{call} has no arguments")));
    };
    let args: Vec<&SqlExpr> = (list.args.iter())
        .filter_map(|arg| match arg {
            FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => Some(e),
            _ => None,
        })
        .collect();
    let [value, SqlExpr::Value(ValueWithSpan { value: Value::SingleQuotedString(name), .. })] = &args[..] else {
        return Some(Err(format!("{call} is not a cast")));
    };
    let parsed =
        Parser::new(&ParsedAs {}).try_with_sql(&format!("CAST(NULL AS {name})")).and_then(|mut p| p.parse_expr());
    Some(match parsed {
        Ok(SqlExpr::Cast { kind, data_type, format, .. }) => {
            Ok(SqlExpr::Cast { kind, expr: Box::new((*value).clone()), data_type, format })
        }
        Ok(other) => Err(format!("{other} is not a cast")),
        Err(e) => Err(e.to_string()),
    })
}

fn literal(value: ScalarValue, metadata: Option<FieldMetadata>) -> Result<Transformed<Expr>> {
    let field = Field::new("", value.data_type(), true);
    let field = match &metadata {
        Some(metadata) => field.with_metadata(metadata.to_hashmap()),
        None => field,
    };
    let literal = |value| Expr::Literal(value, metadata.clone());
    let of = Type::try_from(&field);
    let constant = of.as_ref().ok().map(|of| types::constant(&value, of)).transpose()?.flatten();
    match constant {
        Some(Constant::Cast(text)) => {
            let cast = Cast::new(Box::new(Expr::Literal(ScalarValue::Utf8(Some(text)), None)), value.data_type());
            return Ok(Transformed::yes(Expr::Cast(cast)));
        }
        Some(Constant::Text(text)) => return Ok(Transformed::yes(Expr::Literal(ScalarValue::Utf8(Some(text)), None))),
        None => {}
    }
    let Ok(of) = of else {
        return Ok(Transformed::no(literal(value)));
    };
    if types::has(&of) {
        return Ok(Transformed::no(literal(value)));
    }
    match types::exactly(&value, &of)? {
        Some(same) => self::literal(same, None).map(|made| Transformed::yes(made.data)),
        None => unsupported::<Postgres, _>(format!("the value {value}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::sql::sqlparser::dialect::PostgreSqlDialect;
    use datafusion::sql::sqlparser::parser::Parser;
    use n6k_fusion_sql::quoted_expr;

    fn parsed(sql: &str) -> SqlExpr {
        Parser::new(&PostgreSqlDialect {}).try_with_sql(sql).unwrap().parse_expr().unwrap()
    }

    /// Every string of up to 6 of the characters that matter survives rendering, as a value and as
    /// a name: Postgres's own reading of the text gives it back, with nothing left over.
    #[test]
    fn rendering_round_trips() {
        let alphabet = ['\'', '"', '\\', 'a'];
        let mut strings = vec![String::new()];
        let mut last = strings.clone();
        for _ in 0..6 {
            last = last.iter().flat_map(|s| alphabet.map(|c| format!("{s}{c}"))).collect();
            strings.extend(last.iter().cloned());
        }
        for s in strings.iter().filter(|s| !s.is_empty()) {
            let value = SqlExpr::Value(Value::SingleQuotedString(s.clone()).into());
            let text = format!("SELECT {} AS {}", quoted_expr::<Postgres>(value).unwrap(), quoted(s));
            assert_eq!(read_select(&text), (s.clone(), s.clone()), "{text}");
        }
    }

    #[test]
    fn casts_to_text_as_postgres_does() {
        let table = [PgColumn {
            name: "u".to_owned(),
            origin: (0, 0),
            data_type: Type::Uuid,
            pg_type: "uuid".to_owned(),
            cast: None,
            narrows: false,
            is_supported: true,
            nullable: true,
        }];
        let u = Expr::Column(Column::from_name("u"));
        let to_text =
            n6k_fusion_sql::row_expression::<Postgres>(&Type::Text.cast(&Type::Uuid, u.clone()), "t", &table).unwrap();
        assert_eq!(to_text, "(CAST(\"t\".\"u\" AS VARCHAR))");
        assert!(n6k_fusion_sql::row_expression::<Postgres>(&Type::Uuid.cast(&Type::Text, u), "t", &table).is_err());
    }

    /// Reads `SELECT <string> AS <name>` by Postgres's lexical rules.
    fn read_select(text: &str) -> (String, String) {
        let rest = text.strip_prefix("SELECT ").unwrap();
        let (value, rest) = match rest.strip_prefix("E'") {
            Some(rest) => read_quoted(rest, '\'', true),
            None => read_quoted(rest.strip_prefix('\'').unwrap(), '\'', false),
        };
        let (name, rest) = read_quoted(rest.strip_prefix(" AS \"").unwrap(), '"', false);
        assert_eq!(rest, "", "{text}");
        (value, name)
    }

    fn read_quoted(text: &str, quote: char, backslash_escapes: bool) -> (String, &str) {
        let mut out = String::new();
        let mut chars = text.char_indices().peekable();
        while let Some((i, c)) = chars.next() {
            if backslash_escapes && c == '\\' {
                out.push(chars.next().unwrap().1);
            } else if c != quote {
                out.push(c);
            } else if chars.peek().is_some_and(|(_, next)| *next == quote) {
                out.push(quote);
                chars.next();
            } else {
                return (out, &text[i + 1..]);
            }
        }
        panic!("unterminated: {text}");
    }

    #[test]
    fn refuses_what_it_cannot_quote() {
        assert!(quoted_expr::<Postgres>(parsed("$$x$$")).is_err());
    }
}
