//! DuckDB's SQL: what of it `n6k_fusion_sql` leaves to its `Dialect`. The client is DuckDB too, so a cast or a
//! function means the same here as there.

use std::ops::ControlFlow;

use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::metadata::FieldMetadata;
use datafusion::common::tree_node::{Transformed, TreeNodeRecursion};
use datafusion::common::{Column, ScalarValue};
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::{
    ColumnarValue, Expr, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility, lit,
};
use datafusion::sql::sqlparser::ast::{
    DollarQuotedString, Expr as SqlExpr, FunctionArg, FunctionArgExpr, FunctionArguments, Value, ValueWithSpan,
};
use datafusion::sql::sqlparser::dialect::DuckDbDialect as ParsedAs;
use datafusion::sql::sqlparser::parser::Parser;
use datafusion::sql::unparser::dialect::DuckDBDialect;
use n6k_fusion_core::types::{Columns, Float, Int, Type};
use n6k_fusion_sql::{Dialect, quoted, unsupported};

use crate::types::{self, Column as DuckColumn};

pub struct Duck;

/// What stands for a row's id, and is its name in DuckDB too.
const ROWID: &str = "rowid";

static UNPARSER: std::sync::LazyLock<DuckDBDialect> = std::sync::LazyLock::new(DuckDBDialect::new);

impl Dialect for Duck {
    type Column = DuckColumn;
    const NAME: &'static str = "duckdb";
    const ROW_ID_STAND_IN: &'static str = ROWID;

    fn unparser() -> &'static dyn datafusion::sql::unparser::dialect::Dialect {
        &*UNPARSER
    }

    fn parser() -> &'static dyn datafusion::sql::sqlparser::dialect::Dialect {
        &ParsedAs {}
    }

    fn served(columns: &[DuckColumn]) -> Columns {
        types::served(columns)
    }

    fn has(of: &Type) -> bool {
        of.to_string().parse::<Type>().as_ref() == Ok(of)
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
        format!("(CASE WHEN {column} IS NULL THEN NULL ELSE ''::VARCHAR END)")
    }

    fn served_column(table: &str, column: &DuckColumn) -> String {
        let read = format!("\"{table}\".{}", quoted(&column.name));
        if column.is_supported { read } else { Self::null_or_empty(&read) }
    }

    fn narrowed(table: &str, column: &str) -> String {
        format!("\"{table}\".{}", quoted(column))
    }

    fn row_id(name: &str) -> String {
        format!("\"{}\".{ROWID}", name.replace('"', "\"\""))
    }

    fn cast(input: &Expr, to: &Type, _raw: Option<&Column>) -> Result<Transformed<Expr>> {
        if !Self::has(to) {
            return unsupported::<Self, _>(format!("a cast to {to}"));
        }
        let call = ScalarUDF::new_from_impl(DuckCast::new()).call(vec![input.clone(), lit(to.to_string())]);
        Ok(Transformed::new(call, true, TreeNodeRecursion::Jump))
    }

    /// The text a client says it by, cast to its type.
    fn literal(value: ScalarValue, metadata: Option<FieldMetadata>) -> Result<Transformed<Expr>> {
        let field = Field::new("", value.data_type(), true);
        let field = match &metadata {
            Some(metadata) => field.with_metadata(metadata.to_hashmap()),
            None => field,
        };
        let of = Type::try_from(&field).ok().filter(Self::has);
        match of.and_then(|of| Some((of.write_constant(&value.to_array().ok()?)?, of))) {
            Some((text, of)) => {
                let call = ScalarUDF::new_from_impl(DuckCast::new()).call(vec![lit(text), lit(of.to_string())]);
                Ok(Transformed::new(call, true, TreeNodeRecursion::Jump))
            }
            None => unsupported::<Self, _>(format!("the value {value}")),
        }
    }

    fn quote_value(value: &mut ValueWithSpan) -> ControlFlow<String> {
        match &mut value.value {
            // DuckDB takes no escapes in a string; one with a quote or a backslash goes between `$tag$`s it lacks.
            Value::SingleQuotedString(s) => {
                if s.contains(['\'', '\\', '$']) {
                    let tag = (0..).map(|i| format!("n6k{i}")).find(|tag| !s.contains(tag.as_str()));
                    let tag = tag.expect("a string holds finitely many tags");
                    value.value =
                        Value::DollarQuotedString(DollarQuotedString { value: std::mem::take(s), tag: Some(tag) });
                }
                ControlFlow::Continue(())
            }
            Value::DollarQuotedString(_) | Value::Number(..) | Value::Boolean(_) | Value::Null => {
                ControlFlow::Continue(())
            }
            other => ControlFlow::Break(format!("n6k-fusion does not send the literal {other:?} to duckdb")),
        }
    }

    fn assigned(value: &str, column: &DuckColumn) -> String {
        format!("CAST({value} AS {})", column.duck_type)
    }

    fn rewritten(expr: &SqlExpr) -> Option<Result<SqlExpr, String>> {
        duck_cast(expr)
    }
}

/// `CAST(value AS name)`, by DuckDB's name of the type: the call is rewritten by `Dialect::rewritten`.
#[derive(Debug, PartialEq, Eq, Hash)]
struct DuckCast {
    signature: Signature,
}

const DUCK_CAST: &str = "n6k_duck_cast";

impl DuckCast {
    fn new() -> Self {
        Self { signature: Signature::any(2, Volatility::Immutable) }
    }
}

impl ScalarUDFImpl for DuckCast {
    fn name(&self) -> &str {
        DUCK_CAST
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Null)
    }

    fn invoke_with_args(&self, _: ScalarFunctionArgs) -> Result<ColumnarValue> {
        Err(DataFusionError::NotImplemented("running a duckdb cast".to_owned()))
    }
}

fn duck_cast(call: &SqlExpr) -> Option<Result<SqlExpr, String>> {
    let SqlExpr::Function(function) = call else {
        return None;
    };
    if function.name.to_string() != DUCK_CAST {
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

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{AsArray, RecordBatch};
    use datafusion::arrow::datatypes::Int64Type;
    use datafusion::common::JoinType;
    use datafusion::common::TableReference;
    use datafusion::functions_aggregate::expr_fn::{count, sum};
    use datafusion::logical_expr::{LogicalPlan, LogicalPlanBuilder, LogicalTableSource, cast, col};
    use datafusion::sql::sqlparser::ast::Value;
    use duckdb::Connection;
    use n6k_fusion_sql::{quoted_expr, to_sql};

    use super::*;
    use crate::types::{Tables, describe};

    const ITEMS: &str = "CREATE TABLE main.items (id BIGINT PRIMARY KEY, name VARCHAR, price DOUBLE, cat VARCHAR,
            day DATE, seen TIMESTAMP, cost DECIMAL(10,2), big HUGEINT, noon TIME, seen_tz TIMESTAMPTZ);
        INSERT INTO main.items VALUES
            (1, 'it''s', 1.0, 'x', '2026-01-01', '2026-01-01 10:00:00', 1.25, 170141183460469231731687303715884105727,
                '12:00:00', '2026-01-01 10:00:00+00'),
            (2, 'a\\b', 2.0, 'y', '2026-01-02', '2026-01-02 10:00:00', 2.50, 2, '12:00:01', '2026-01-02 10:00:00+00'),
            (3, '$n6k0$', 3.0, 'x', '2026-01-03', '2026-01-03 10:00:00', 3.75, 3, '12:00:02', '2026-01-03 10:00:00+00'),
            (4, 'plain', 10.0, 'y', '2026-01-04', '2026-01-04 10:00:00', 4.00, 4, '12:00:03', '2026-01-04 10:00:00+00');";

    fn opened() -> (Connection, Tables) {
        let connection = Connection::open_in_memory().unwrap();
        connection.execute_batch(ITEMS).unwrap();
        let tables = describe(&connection, "memory").unwrap();
        let tables = tables.into_iter().map(|t| ((t.schema, t.name), t.columns)).collect();
        (connection, tables)
    }

    fn items(tables: &Tables) -> LogicalPlanBuilder {
        let schema = types::served(&tables[&("main".to_owned(), "items".to_owned())]).arrow().clone();
        let source = Arc::new(LogicalTableSource::new(schema));
        LogicalPlanBuilder::scan(TableReference::partial("main", "items"), source, None).unwrap()
    }

    /// A constant of the type `column` is served as, as a client says it.
    fn constant(tables: &Tables, column: &str, text: &str) -> Expr {
        let columns = types::served(&tables[&("main".to_owned(), "items".to_owned())]);
        let field = columns.arrow().field_with_name(column).unwrap().clone();
        let of = Type::try_from(&field).unwrap();
        let value = ScalarValue::try_from_array(&of.read_constant(text).unwrap(), 0).unwrap();
        let metadata = (!field.metadata().is_empty()).then(|| FieldMetadata::from(field.metadata().clone()));
        Expr::Literal(value, metadata)
    }

    fn run(connection: &Connection, tables: &Tables, plan: &LogicalPlan) -> Vec<RecordBatch> {
        let sql = to_sql::<Duck>(plan, tables).unwrap();
        connection.prepare(&sql).unwrap().query_arrow([]).unwrap().collect()
    }

    /// As BIGINTs, as the plan's schema would have them.
    fn ints(batches: &[RecordBatch], column: usize) -> Vec<i64> {
        let int = |b: &RecordBatch| {
            let field = b.schema_ref().field(column).clone();
            let held = Type::Int(n6k_fusion_core::types::Int::I64).fit_of(&field, b.column(column)).unwrap();
            held.as_primitive::<Int64Type>().values().to_vec()
        };
        batches.iter().flat_map(int).collect()
    }

    #[test]
    fn counts_a_scan_of_no_columns() {
        let (connection, tables) = opened();
        let schema = types::served(&tables[&("main".to_owned(), "items".to_owned())]).arrow().clone();
        let source = Arc::new(LogicalTableSource::new(schema));
        let none = LogicalPlanBuilder::scan(TableReference::partial("main", "items"), source, Some(vec![])).unwrap();
        let counted = datafusion::functions_aggregate::expr_fn::count(lit(1));
        let plan = none.aggregate(Vec::<Expr>::new(), [counted]).unwrap().build().unwrap();
        assert_eq!(ints(&run(&connection, &tables, &plan), 0), [4]);
    }

    #[test]
    fn typed_cast_reads_the_column_below() {
        let (connection, tables) = opened();
        let wide = Type::Decimal(n6k_fusion_core::types::Decimal::new(38, 0).unwrap());
        let summed = sum(cast(col("id"), datafusion::arrow::datatypes::DataType::Decimal128(38, 0))).alias("s");
        let aggregate = items(&tables).aggregate(Vec::<Expr>::new(), [summed]).unwrap();
        let huge = Type::Int(n6k_fusion_core::types::Int::I128);
        let plan = aggregate.project([huge.cast(&wide, col("s")).alias("s")]).unwrap().build().unwrap();
        let found = run(&connection, &tables, &plan);
        assert_eq!(datafusion::arrow::util::display::array_value_to_string(found[0].column(0), 0).unwrap(), "10");
    }

    #[test]
    fn plans_run_in_duckdb() {
        let (connection, tables) = opened();
        for (name, id) in [("it's", 1), ("a\\b", 2), ("$n6k0$", 3)] {
            let plan = items(&tables).filter(col("name").eq(lit(name))).unwrap().project([col("id")]).unwrap();
            assert_eq!(ints(&run(&connection, &tables, &plan.build().unwrap()), 0), [id], "{name}");
        }
        for (column, text, id) in [
            ("day", "2026-01-02", 2),
            ("seen", "2026-01-03 10:00:00", 3),
            ("cost", "3.75", 3),
            ("big", "170141183460469231731687303715884105727", 1),
            ("price", "10.0", 4),
            ("noon", "12:00:02", 3),
            ("seen_tz", "2026-01-02 10:00:00+00", 2),
        ] {
            let equal = col(column).eq(constant(&tables, column, text));
            let plan = items(&tables).filter(equal).unwrap().project([col("id")]).unwrap().build().unwrap();
            assert_eq!(ints(&run(&connection, &tables, &plan), 0), [id], "{column}");
        }
        let cheap = items(&tables).filter(col("price").lt(lit(5.0))).unwrap();
        // As fusion sums integers: as DuckDB's HUGEINT.
        let summed = sum(cast(col("id"), datafusion::arrow::datatypes::DataType::Decimal128(38, 0)));
        let by_cat = cheap.aggregate([col("cat")], [count(col("id")), summed]).unwrap();
        let by_cat = by_cat.sort([col("cat").sort(true, false)]).unwrap().build().unwrap();
        let found = run(&connection, &tables, &by_cat);
        assert_eq!((ints(&found, 1), ints(&found, 2)), (vec![2, 1], vec![4, 2]));
        let other = items(&tables).alias("o").unwrap().build().unwrap();
        let joined = items(&tables).join(other, JoinType::Inner, (vec!["cat"], vec!["cat"]), None).unwrap();
        let id = Expr::Column(Column::new(Some(TableReference::partial("main", "items")), "id"));
        let joined = joined.project([id.clone()]).unwrap().sort([id.sort(true, false)]).unwrap();
        let joined = joined.limit(0, Some(3)).unwrap().build().unwrap();
        assert_eq!(ints(&run(&connection, &tables, &joined), 0), [1, 1, 2]);
    }

    /// Every string of up to 5 of the characters that matter survives rendering, as a value and as a name: DuckDB's
    /// own reading of the text gives it back.
    #[test]
    fn rendering_round_trips() {
        let connection = Connection::open_in_memory().unwrap();
        let alphabet = ['\'', '"', '\\', '$', 'a'];
        let mut strings = vec![String::new()];
        let mut last = strings.clone();
        for _ in 0..5 {
            last = last.iter().flat_map(|s| alphabet.map(|c| format!("{s}{c}"))).collect();
            strings.extend(last.iter().cloned());
        }
        for s in strings.iter().filter(|s| !s.is_empty()) {
            let value = SqlExpr::Value(Value::SingleQuotedString(s.clone()).into());
            let text = format!("SELECT {} AS {}", quoted_expr::<Duck>(value).unwrap(), quoted(s));
            let mut statement = connection.prepare(&text).unwrap();
            let read: String = statement.query_row([], |row| row.get(0)).unwrap();
            assert_eq!(read, *s, "{text}");
            assert_eq!(statement.column_name(0).unwrap(), s, "{text}");
        }
    }
}
