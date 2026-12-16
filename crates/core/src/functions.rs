//! `HAS_FUNCTION`: which DuckDB calls DataFusion may answer, a few of them differently
//! (docs/differences.md). The client pushes a call to the server only on a yes, so a no keeps it on the
//! client and costs only pushdown.
//!
//! Names and argument types are DuckDB's spelling (`*`, `~~`, `count_star`; `DOUBLE`, `VARCHAR`).

const FLOATS: &[&str] = &["DOUBLE", "FLOAT"];
const INTEGERS: &[&str] = &["BIGINT", "INTEGER", "SMALLINT", "TINYINT"];
const ORDERED: &[&str] = &["DOUBLE", "FLOAT", "BIGINT", "INTEGER", "SMALLINT", "TINYINT", "VARCHAR", "DATE"];

pub fn has_function(name: &str, args: &[String]) -> bool {
    let name = name.to_ascii_lowercase();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let same_float = |a: &[&str]| matches!(a, [x, y] if x == y && FLOATS.contains(x));
    match name.as_str() {
        // Integers' `/` differs: DuckDB's is float division. The rest raise on overflow (`checked`).
        "+" | "-" | "*" => same_float(&args) || matches!(args[..], [x, y] if x == y && INTEGERS.contains(&x)),
        "/" => same_float(&args),
        "count_star" => args.is_empty(),
        "count" => args.len() == 1,
        // DuckDB sums integers into HUGEINT; DataFusion into BIGINT.
        "sum" | "avg" => matches!(args[..], [x] if FLOATS.contains(&x)),
        "min" | "max" => matches!(args[..], [x] if ORDERED.contains(&x)),
        // Served with known differences, docs/differences.md.
        "upper" | "lower" => args == ["VARCHAR"],
        "~~" => args == ["VARCHAR", "VARCHAR"],
        // `!~~` (NOT LIKE): DataFusion's Substrait consumer has no `not_like`.
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn has(name: &str, args: &[&str]) -> bool {
        has_function(name, &args.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>())
    }

    #[test]
    fn answers() {
        assert!(has("*", &["DOUBLE", "DOUBLE"]));
        assert!(has("+", &["BIGINT", "BIGINT"]));
        assert!(!has("+", &["BIGINT", "INTEGER"]));
        assert!(!has("*", &["DOUBLE", "INTEGER"]));
        assert!(!has("/", &["INTEGER", "INTEGER"]));
        assert!(has("Upper", &["VARCHAR"]));
        assert!(!has("!~~", &["VARCHAR", "VARCHAR"]));
        assert!(has("MIN", &["VARCHAR"]));
        assert!(!has("sum", &["BIGINT"]));
        assert!(has("count_star", &[]));
        assert!(!has("count_star", &["INTEGER"]));
    }
}
