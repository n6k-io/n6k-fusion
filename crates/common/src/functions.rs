//! The functions the server runs, each by DataFusion's name and, where a DuckDB client may hand it over, DuckDB's.
//! A DuckDB client asks `HAS_FUNCTION` by DuckDB's name, and computes those the server lacks itself; the server's own
//! SQL and a client's plan may call any of them by DataFusion's.
//!
//! Operators go by DuckDB's spelling, which the executor's `undeclared` gives them too (`*`, `~~`).

use std::sync::LazyLock;

use arrow::datatypes::DataType;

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
    /// What its answer is cast to, as DuckDB types it.
    pub returns: Option<Type>,
}

fn function(datafusion: &'static str, duckdb: &'static [&'static str], args: Args, leakproof: bool) -> Function {
    Function { datafusion, duckdb, args, leakproof, cast_args: None, returns: None }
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
        function("divide_int", &[], pairs(&FLOATS), false),
        function("divide_int", &[], pairs(&INTEGERS), false),
        function("~~", &["~~"], Args::Of(vec![vec![Type::Text, Type::Text]]), false),
        function("count", &["count_star"], Args::Of(vec![vec![]]), true),
        function("count", &["count"], Args::AnyOne, true),
        function("sum", &["sum"], singles(&FLOATS), true),
        // As DuckDB's HUGEINT: DataFusion's own sum of integers wraps.
        Function {
            cast_args: Some(DataType::Decimal128(38, 0)),
            returns: Some(Type::Int(Int::I128)),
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
        function("factorial", &["factorial"], singles(&[Type::Int(Int::I32)]), false),
        // DataFusion's own takes BIGINT alone; DuckDB has no such call.
        function("factorial", &[], singles(&[Type::Int(Int::I64)]), false),
        function("sin", &["sin"], Args::Of(vec![vec![Type::Float(Float::F32)], vec![Type::Float(Float::F64)]]), false),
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
                vec![Type::Int(Int::I16), Type::Int(Int::I32)],
                vec![Type::Int(Int::I32), Type::Int(Int::I32)],
                vec![Type::Int(Int::I64), Type::Int(Int::I32)],
                vec![Type::Int(Int::I8), Type::Int(Int::I32)],
            ]),
            false,
        ),
        function("bit_length", &["bit_length"], Args::Of(vec![vec![Type::Text]]), false),
        function("character_length", &["length", "char_length"], Args::Of(vec![vec![Type::Text]]), false),
        function("concat_ws", &["concat_ws"], Args::Of(vec![vec![Type::Text, Type::Text]]), false),
        function("ends_with", &["ends_with"], Args::Of(vec![vec![Type::Text, Type::Text]]), false),
        function("left", &["left"], Args::Of(vec![vec![Type::Text, Type::Int(Int::I32)]]), false),
        function("ltrim", &["ltrim"], Args::Of(vec![vec![Type::Text], vec![Type::Text, Type::Text]]), false),
        function(
            "regexp_replace",
            &["regexp_replace"],
            Args::Of(vec![vec![Type::Text, Type::Text, Type::Text]]),
            false,
        ),
        function("repeat", &["repeat"], Args::Of(vec![vec![Type::Text, Type::Int(Int::I64)]]), false),
        function("replace", &["replace"], Args::Of(vec![vec![Type::Text, Type::Text, Type::Text]]), false),
        function("reverse", &["reverse"], Args::Of(vec![vec![Type::Text]]), false),
        function("right", &["right"], Args::Of(vec![vec![Type::Text, Type::Int(Int::I32)]]), false),
        function("rtrim", &["rtrim"], Args::Of(vec![vec![Type::Text], vec![Type::Text, Type::Text]]), false),
        function("starts_with", &["starts_with"], Args::Of(vec![vec![Type::Text, Type::Text]]), false),
        function("btrim", &["trim"], Args::Of(vec![vec![Type::Text], vec![Type::Text, Type::Text]]), false),
        function("power", &[], pairs(&[Type::Float(Float::F64)]), false),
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

/// Those of DuckDB's that DataFusion lacks: its name, what it takes, and what it answers. `MOMENT` is a day or a timestamp
/// of any kind, `ANY` is every type, and `#n` is the type of the argument `n`, from 0.
const DUCKDB_ONLY: &[(&str, &[&str], &str)] = &[
    ("strftime", &["MOMENT", "VARCHAR"], "VARCHAR"),
    ("strptime", &["VARCHAR", "VARCHAR"], "TIMESTAMP"),
    ("try_strptime", &["VARCHAR", "VARCHAR"], "TIMESTAMP"),
    ("century", &["MOMENT"], "BIGINT"),
    ("date_diff", &["VARCHAR", "MOMENT", "MOMENT"], "BIGINT"),
    ("date_sub", &["VARCHAR", "MOMENT", "MOMENT"], "BIGINT"),
    ("datediff", &["VARCHAR", "MOMENT", "MOMENT"], "BIGINT"),
    ("datesub", &["VARCHAR", "MOMENT", "MOMENT"], "BIGINT"),
    ("day", &["MOMENT"], "BIGINT"),
    ("dayname", &["MOMENT"], "VARCHAR"),
    ("dayofmonth", &["MOMENT"], "BIGINT"),
    ("dayofweek", &["MOMENT"], "BIGINT"),
    ("dayofyear", &["MOMENT"], "BIGINT"),
    ("decade", &["MOMENT"], "BIGINT"),
    ("epoch", &["MOMENT"], "DOUBLE"),
    ("epoch_ms", &["MOMENT"], "BIGINT"),
    ("epoch_us", &["MOMENT"], "BIGINT"),
    ("hour", &["MOMENT"], "BIGINT"),
    ("isodow", &["MOMENT"], "BIGINT"),
    ("isoyear", &["MOMENT"], "BIGINT"),
    ("last_day", &["MOMENT"], "DATE"),
    ("minute", &["MOMENT"], "BIGINT"),
    ("month", &["MOMENT"], "BIGINT"),
    ("monthname", &["MOMENT"], "VARCHAR"),
    ("quarter", &["MOMENT"], "BIGINT"),
    ("second", &["MOMENT"], "BIGINT"),
    ("time_bucket", &["INTERVAL", "MOMENT"], "#1"),
    ("week", &["MOMENT"], "BIGINT"),
    ("weekday", &["MOMENT"], "BIGINT"),
    ("weekofyear", &["MOMENT"], "BIGINT"),
    ("year", &["MOMENT"], "BIGINT"),
    ("yearweek", &["MOMENT"], "BIGINT"),
    ("damerau_levenshtein", &["VARCHAR", "VARCHAR"], "BIGINT"),
    ("format_bytes", &["BIGINT"], "VARCHAR"),
    ("hamming", &["VARCHAR", "VARCHAR"], "BIGINT"),
    ("jaccard", &["VARCHAR", "VARCHAR"], "DOUBLE"),
    ("jaro_similarity", &["VARCHAR", "VARCHAR"], "DOUBLE"),
    ("jaro_winkler_similarity", &["VARCHAR", "VARCHAR"], "DOUBLE"),
    ("prefix", &["VARCHAR", "VARCHAR"], "BOOLEAN"),
    ("regexp_extract", &["VARCHAR", "VARCHAR"], "VARCHAR"),
    ("regexp_extract", &["VARCHAR", "VARCHAR", "BIGINT"], "VARCHAR"),
    ("regexp_full_match", &["VARCHAR", "VARCHAR"], "BOOLEAN"),
    ("regexp_matches", &["VARCHAR", "VARCHAR"], "BOOLEAN"),
    ("str_split", &["VARCHAR", "VARCHAR"], "VARCHAR[]"),
    ("string_split", &["VARCHAR", "VARCHAR"], "VARCHAR[]"),
    ("strip_accents", &["VARCHAR"], "VARCHAR"),
    ("suffix", &["VARCHAR", "VARCHAR"], "BOOLEAN"),
    ("url_decode", &["VARCHAR"], "VARCHAR"),
    ("url_encode", &["VARCHAR"], "VARCHAR"),
    ("even", &["DOUBLE"], "DOUBLE"),
    ("gamma", &["DOUBLE"], "DOUBLE"),
    ("isfinite", &["DOUBLE"], "BOOLEAN"),
    ("isinf", &["DOUBLE"], "BOOLEAN"),
    ("lgamma", &["DOUBLE"], "DOUBLE"),
    ("aggregate arg_max", &["ANY", "ANY"], "#0"),
    ("aggregate arg_min", &["ANY", "ANY"], "#0"),
    ("aggregate count_if", &["BOOLEAN"], "HUGEINT"),
    ("aggregate entropy", &["ANY"], "DOUBLE"),
    ("aggregate kurtosis", &["DOUBLE"], "DOUBLE"),
    ("aggregate max_by", &["ANY", "ANY"], "#0"),
    ("aggregate min_by", &["ANY", "ANY"], "#0"),
    ("aggregate mode", &["ANY"], "#0"),
    ("aggregate product", &["DOUBLE"], "DOUBLE"),
    ("aggregate skewness", &["DOUBLE"], "DOUBLE"),
];

/// The names of DuckDB's functions that DataFusion lacks, and whether each is over rows.
pub fn duckdb_only() -> impl Iterator<Item = (&'static str, bool)> {
    DUCKDB_ONLY.iter().map(|(name, ..)| name.strip_prefix("aggregate ").map_or((*name, false), |name| (name, true)))
}

/// What one of `duckdb_only` answers of `args`; `None` where it does not take them.
pub fn duckdb_only_answers(name: &str, args: &[Type]) -> Option<Type> {
    let takes = |takes: &str, given: &Type| match takes {
        "ANY" => true,
        "MOMENT" => {
            let given = given.to_string();
            given == "DATE" || given.starts_with("TIMESTAMP")
        }
        _ => takes.parse().is_ok_and(|of| given.widens_to(&of)),
    };
    let mut overloads = DUCKDB_ONLY.iter().filter(|(own, ..)| own.trim_start_matches("aggregate ") == name);
    let (.., returns) = overloads
        .find(|(_, own, _)| own.len() == args.len() && own.iter().zip(args).all(|(own, given)| takes(own, given)))?;
    match returns.strip_prefix('#') {
        Some(at) => args.get(at.parse::<usize>().ok()?).cloned(),
        None => returns.parse().ok(),
    }
}

/// For a DuckDB client, by DuckDB's name.
pub fn has_function(name: &str, args: &[Type]) -> bool {
    FUNCTIONS.iter().any(|f| f.duckdb.iter().any(|d| d.eq_ignore_ascii_case(name)) && f.args.take(args))
}

/// What `name`, by DataFusion's name, answers of arguments of `args` that it takes; `None` for one that is not typed here.
pub fn answers(name: &str, args: &[Type]) -> Option<Type> {
    if let Some(returns) = listed(name, args)?.returns.clone() {
        return Some(returns);
    }
    Some(match name {
        "+" | "-" | "*" | "/" | "divide_int" | "min" | "max" | "abs" | "ceil" | "floor" | "round" => {
            args.first()?.clone()
        }
        "acos" | "atan" | "atan2" | "cos" | "exp" | "sin" | "tan" => match args.first()? {
            Type::Float(of) => Type::Float(*of),
            _ => Type::Float(Float::F64),
        },
        "sum" | "avg" | "power" => Type::Float(Float::F64),
        "count" | "character_length" | "bit_length" => Type::Int(Int::I64),
        "factorial" => Type::Int(Int::I128),
        "~~" | "ends_with" | "starts_with" | "iszero" => Type::Boolean,
        "upper" | "lower" | "concat_ws" | "left" | "right" | "ltrim" | "rtrim" | "btrim" | "regexp_replace"
        | "repeat" | "replace" | "reverse" => Type::Text,
        _ => return None,
    })
}

/// DataFusion's name of the function Substrait calls `name`.
pub fn of_substrait(name: &str) -> Option<&'static str> {
    FUNCTIONS.iter().find(|f| substrait_name(f).eq_ignore_ascii_case(name)).map(|f| f.datafusion)
}

pub fn allows(name: &str, args: &[Type]) -> bool {
    listed(name, args).is_some()
}

/// Substrait's name of what a DuckDB client calls `name`, where the names differ.
pub fn substrait_of_duckdb(name: &str) -> Option<&'static str> {
    let found = FUNCTIONS.iter().find(|f| f.duckdb.iter().any(|d| d.eq_ignore_ascii_case(name)))?;
    let called = substrait_name(found);
    (!called.eq_ignore_ascii_case(name)).then_some(called)
}

/// The calls a client makes without asking, by Substrait's names.
const ALWAYS: [&str; 14] = [
    "equal",
    "not_equal",
    "lt",
    "lte",
    "gt",
    "gte",
    "and",
    "or",
    "is_distinct_from",
    "is_not_distinct_from",
    "not",
    "is_null",
    "is_not_null",
    "coalesce",
];

pub fn substrait_name(function: &Function) -> &'static str {
    match function.datafusion {
        "+" => "add",
        "-" => "subtract",
        "*" => "multiply",
        "/" => "divide",
        "~~" => "like",
        name => name,
    }
}

/// As `ALWAYS`, over a window.
pub const WINDOWS: [&str; 11] = [
    "row_number",
    "rank",
    "dense_rank",
    "percent_rank",
    "cume_dist",
    "ntile",
    "first_value",
    "last_value",
    "nth_value",
    "lead",
    "lag",
];

/// By Substrait's name, bare or compound (`add:i64_i64`): whether Substrait's meaning of it is served.
pub fn has_substrait(name: &str) -> bool {
    let bare = name.split_once(':').map_or(name, |(bare, _)| bare);
    ALWAYS.iter().chain(&WINDOWS).any(|a| a.eq_ignore_ascii_case(bare))
        || FUNCTIONS.iter().any(|f| substrait_name(f).eq_ignore_ascii_case(bare))
}

/// Each once: those a client sends without asking, then those of `functions`.
pub fn substrait_names() -> Vec<&'static str> {
    let mut names: Vec<&'static str> = ALWAYS.into_iter().chain(WINDOWS).collect();
    for function in FUNCTIONS.iter() {
        if !names.contains(&substrait_name(function)) {
            names.push(substrait_name(function));
        }
    }
    names
}

/// Each call a DuckDB client may ask for, as `(DuckDB's name, Substrait's, argument types)`. One of any type is asked
/// as BIGINT.
pub fn calls() -> Vec<(&'static str, &'static str, Vec<Type>)> {
    let mut all = Vec::new();
    for f in FUNCTIONS.iter() {
        let each = match &f.args {
            Args::Of(each) => each.clone(),
            Args::AnyOne => vec![vec![Type::Int(Int::I64)]],
        };
        for name in f.duckdb {
            all.extend(each.iter().map(|args| (*name, substrait_name(f), args.clone())));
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
    fn duckdb_names_its_own_way() {
        assert_eq!(substrait_of_duckdb("char_length"), Some("character_length"));
        assert_eq!(substrait_of_duckdb("length"), Some("character_length"));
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
    fn says_what_every_call_answers() {
        for f in functions() {
            let each = match &f.args {
                Args::Of(each) => each.clone(),
                Args::AnyOne => vec![vec![Type::Text]],
            };
            assert!(each.iter().all(|args| super::answers(f.datafusion, args).is_some()), "{}", f.datafusion);
        }
    }

    #[test]
    fn every_type_duckdbs_own_name_is_one() {
        for (name, args, returns) in DUCKDB_ONLY {
            let known = |of: &&str| ["ANY", "MOMENT", "#0", "#1"].contains(of) || of.parse::<Type>().is_ok();
            assert!(args.iter().chain([returns]).all(known), "{name}");
        }
        let answers = |name: &str, args: &[&str]| {
            duckdb_only_answers(name, &args.iter().map(|of| of.parse().unwrap()).collect::<Vec<_>>())
        };
        assert_eq!(answers("strftime", &["TIMESTAMP_NS", "VARCHAR"]), Some(Type::Text));
        assert_eq!(answers("strftime", &["VARCHAR", "VARCHAR"]), None);
        assert_eq!(answers("arg_max", &["DATE", "DOUBLE"]), Some(Type::Date));
    }

    #[test]
    fn knows_every_call_it_lists() {
        for (name, _, args) in calls() {
            assert!(has_function(name, &args), "{name}({args:?})");
        }
    }

    #[test]
    fn supports_every_call_it_lists_by_substrait_name() {
        for (name, substrait, args) in calls() {
            assert!(has_substrait(substrait), "{name}({args:?}) as {substrait}");
        }
        assert!(has_substrait("add:i64_i64"));
        assert!(has_substrait("is_not_distinct_from"));
        assert!(!has_substrait("no_such_function"));
    }
}
