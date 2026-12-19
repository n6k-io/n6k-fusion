//! The functions the server runs, each by DataFusion's name and, where a DuckDB client may hand it over, DuckDB's.
//! A DuckDB client asks `HAS_FUNCTION` by DuckDB's name, and computes those the server lacks itself; the server's own
//! SQL and a client's plan may call any of them by DataFusion's.
//!
//! Operators go by DuckDB's spelling, which the executor's `undeclared` gives them too (`*`, `~~`).

use std::sync::LazyLock;

use datafusion::arrow::datatypes::DataType;

use crate::types::{Float, Int, Type};

const FLOATS: [Type; 2] = [Type::Float(Float::F64), Type::Float(Float::F32)];
const INTEGERS: [Type; 4] = [Type::Int(Int::I64), Type::Int(Int::I32), Type::Int(Int::I16), Type::Int(Int::I8)];

fn ordered() -> Vec<Type> {
    [&FLOATS[..], &INTEGERS, &[Type::Text, Type::Date]].concat()
}

/// What a function takes.
pub enum Args {
    /// Each of these.
    Of(Vec<Vec<Type>>),
    /// One argument, of any type.
    AnyOne,
}

impl Args {
    fn take(&self, given: &[Type]) -> bool {
        match self {
            Self::Of(each) => each.iter().any(|args| args == given),
            Self::AnyOne => given.len() == 1,
        }
    }
}

pub struct Function {
    pub datafusion: &'static str,
    /// What a DuckDB client calls it; none if DuckDB has no such function, or gives other answers.
    pub duckdb: &'static [&'static str],
    pub args: Args,
    /// It cannot fail, so it may run on rows a grant filter has yet to drop.
    pub leakproof: bool,
    /// Its arguments are cast to this first, so that it answers as DuckDB's does.
    pub cast_args: Option<DataType>,
}

fn function(datafusion: &'static str, duckdb: &'static [&'static str], args: Args, leakproof: bool) -> Function {
    Function { datafusion, duckdb, args, leakproof, cast_args: None }
}

fn pairs(types: &[Type]) -> Args {
    Args::Of(types.iter().map(|t| vec![t.clone(), t.clone()]).collect())
}

fn singles(types: &[Type]) -> Args {
    Args::Of(types.iter().map(|t| vec![t.clone()]).collect())
}

static FUNCTIONS: LazyLock<Vec<Function>> = LazyLock::new(|| {
    let operators = ["+", "-", "*"].into_iter().flat_map(|op| {
        let name: &'static [&'static str] = match op {
            "+" => &["+"],
            "-" => &["-"],
            _ => &["*"],
        };
        // Integers' raise on overflow (`checked`).
        [function(op, name, pairs(&FLOATS), true), function(op, name, pairs(&INTEGERS), false)]
    });
    let mut all: Vec<Function> = operators.collect();
    all.extend([
        // Integers' `/` differs: DuckDB's is float division.
        function("/", &["/"], pairs(&FLOATS), true),
        function("~~", &["~~"], Args::Of(vec![vec![Type::Text, Type::Text]]), false),
        function("count", &["count_star"], Args::Of(vec![vec![]]), true),
        function("count", &["count"], Args::AnyOne, true),
        function("sum", &["sum"], singles(&FLOATS), true),
        // As DuckDB's HUGEINT: DataFusion's own sum of integers wraps.
        Function {
            cast_args: Some(DataType::Decimal128(38, 0)),
            ..function("sum", &["sum"], singles(&INTEGERS), false)
        },
        function("avg", &["avg"], singles(&FLOATS), true),
        function("min", &["min"], singles(&ordered()), true),
        function("max", &["max"], singles(&ordered()), true),
        // Served with known differences, docs/differences.md.
        function("upper", &["upper"], singles(&[Type::Text]), true),
        function("lower", &["lower"], singles(&[Type::Text]), true),
        function(
            "abs",
            &["abs"],
            Args::Of(vec![
                vec![Type::Float(Float::F32)],
                vec![Type::Float(Float::F64)],
                vec![Type::Int(Int::I16)],
                vec![Type::Int(Int::I32)],
                vec![Type::Int(Int::I64)],
                vec![Type::Int(Int::I8)],
            ]),
            false,
        ),
        function(
            "acos",
            &["acos"],
            Args::Of(vec![vec![Type::Float(Float::F32)], vec![Type::Float(Float::F64)]]),
            false,
        ),
        function(
            "atan",
            &["atan"],
            Args::Of(vec![vec![Type::Float(Float::F32)], vec![Type::Float(Float::F64)]]),
            false,
        ),
        function(
            "atan2",
            &["atan2"],
            Args::Of(vec![
                vec![Type::Float(Float::F32), Type::Float(Float::F32)],
                vec![Type::Float(Float::F64), Type::Float(Float::F64)],
            ]),
            false,
        ),
        function("cos", &["cos"], Args::Of(vec![vec![Type::Float(Float::F32)], vec![Type::Float(Float::F64)]]), false),
        function(
            "exp",
            &["exp"],
            Args::Of(vec![vec![Type::Float(Float::F32)], vec![Type::Float(Float::F64)], vec![Type::Int(Int::I64)]]),
            false,
        ),
        function("factorial", &["factorial"], Args::Of(vec![vec![Type::Int(Int::I32)]]), false),
        function("sin", &["sin"], Args::Of(vec![vec![Type::Float(Float::F32)], vec![Type::Float(Float::F64)]]), false),
        function(
            "sqrt",
            &["sqrt"],
            Args::Of(vec![vec![Type::Float(Float::F32)], vec![Type::Float(Float::F64)], vec![Type::Int(Int::I64)]]),
            false,
        ),
        function("tan", &["tan"], Args::Of(vec![vec![Type::Float(Float::F32)], vec![Type::Float(Float::F64)]]), false),
        function(
            "ceil",
            &["ceil"],
            Args::Of(vec![vec![Type::Float(Float::F32)], vec![Type::Float(Float::F64)]]),
            false,
        ),
        function(
            "floor",
            &["floor"],
            Args::Of(vec![vec![Type::Float(Float::F32)], vec![Type::Float(Float::F64)]]),
            false,
        ),
        function(
            "round",
            &["round"],
            Args::Of(vec![
                vec![Type::Float(Float::F32), Type::Int(Int::I32)],
                vec![Type::Float(Float::F64), Type::Int(Int::I32)],
                vec![Type::Int(Int::I16), Type::Int(Int::I32)],
                vec![Type::Int(Int::I32), Type::Int(Int::I32)],
                vec![Type::Int(Int::I64), Type::Int(Int::I32)],
                vec![Type::Int(Int::I8), Type::Int(Int::I32)],
            ]),
            false,
        ),
        function("bit_length", &["bit_length"], Args::Of(vec![vec![Type::Text]]), false),
        function("character_length", &["length"], Args::Of(vec![vec![Type::Text]]), false),
        function("concat_ws", &["concat_ws"], Args::Of(vec![vec![Type::Text, Type::Text]]), false),
        function("ends_with", &["ends_with"], Args::Of(vec![vec![Type::Text, Type::Text]]), false),
        function("left", &["left"], Args::Of(vec![vec![Type::Text, Type::Int(Int::I32)]]), false),
        function("lpad", &["lpad"], Args::Of(vec![vec![Type::Text, Type::Int(Int::I32), Type::Text]]), false),
        function("ltrim", &["ltrim"], Args::Of(vec![vec![Type::Text], vec![Type::Text, Type::Text]]), false),
        function(
            "regexp_replace",
            &["regexp_replace"],
            Args::Of(vec![vec![Type::Text, Type::Text, Type::Text]]),
            false,
        ),
        function(
            "repeat",
            &["repeat"],
            Args::Of(vec![
                vec![Type::Text, Type::Int(Int::I64)],
                vec![Type::Text, Type::Int(Int::I64), Type::Int(Int::I64)],
            ]),
            false,
        ),
        function("replace", &["replace"], Args::Of(vec![vec![Type::Text, Type::Text, Type::Text]]), false),
        function("reverse", &["reverse"], Args::Of(vec![vec![Type::Text]]), false),
        function("right", &["right"], Args::Of(vec![vec![Type::Text, Type::Int(Int::I32)]]), false),
        function("rpad", &["rpad"], Args::Of(vec![vec![Type::Text, Type::Int(Int::I32), Type::Text]]), false),
        function("rtrim", &["rtrim"], Args::Of(vec![vec![Type::Text], vec![Type::Text, Type::Text]]), false),
        function("starts_with", &["starts_with"], Args::Of(vec![vec![Type::Text, Type::Text]]), false),
        function("btrim", &["trim"], Args::Of(vec![vec![Type::Text], vec![Type::Text, Type::Text]]), false),
        function("power", &["**", "pow", "power"], pairs(&[Type::Float(Float::F64)]), false),
        function("iszero", &[], singles(&FLOATS), true),
    ]);
    all
});

pub fn functions() -> &'static [Function] {
    &FUNCTIONS
}

/// By DataFusion's name.
pub fn listed(name: &str, args: &[Type]) -> Option<&'static Function> {
    FUNCTIONS.iter().find(|f| f.datafusion.eq_ignore_ascii_case(name) && f.args.take(args))
}

/// For a DuckDB client, by DuckDB's name.
pub fn has_function(name: &str, args: &[Type]) -> bool {
    FUNCTIONS.iter().any(|f| f.duckdb.iter().any(|d| d.eq_ignore_ascii_case(name)) && f.args.take(args))
}

pub fn allows(name: &str, args: &[Type]) -> bool {
    listed(name, args).is_some()
}

/// The DataFusion function a DuckDB client calls by `name`, where the names differ.
pub fn datafusion_name(name: &str) -> Option<&'static str> {
    let found = FUNCTIONS.iter().find(|f| f.duckdb.iter().any(|d| d.eq_ignore_ascii_case(name)))?;
    (!found.datafusion.eq_ignore_ascii_case(name)).then_some(found.datafusion)
}

/// Each call a DuckDB client may ask for, as `(name, argument types)`. One of any type is asked as BIGINT.
pub fn calls() -> Vec<(&'static str, Vec<Type>)> {
    let mut all = Vec::new();
    for f in FUNCTIONS.iter() {
        let each = match &f.args {
            Args::Of(each) => each.clone(),
            Args::AnyOne => vec![vec![Type::Int(Int::I64)]],
        };
        for name in f.duckdb {
            all.extend(each.iter().map(|args| (*name, args.clone())));
        }
    }
    all
}

#[cfg(test)]
mod tests {
    use super::*;

    fn has(name: &str, args: &[&str]) -> bool {
        has_function(name, &args.iter().map(|s| s.parse().unwrap()).collect::<Vec<_>>())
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
        assert!(has("sum", &["BIGINT"]));
        assert!(!has("iszero", &["DOUBLE"]));
        assert!(has("count_star", &[]));
        assert!(!has("count_star", &["INTEGER"]));
    }

    #[test]
    fn knows_every_call_it_lists() {
        for (name, args) in calls() {
            assert!(has_function(name, &args), "{name}({args:?})");
        }
    }
}
