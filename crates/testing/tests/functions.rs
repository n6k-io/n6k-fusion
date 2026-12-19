//! Each function the server runs for a DuckDB client answers as DuckDB's does: over the same values, the same rows, or
//! an error in both. `discover` prints the calls DataFusion and DuckDB answer alike, for the list.

use std::collections::{BTreeMap, BTreeSet};

use datafusion::prelude::SessionContext;
use duckdb::Connection;
use n6k_fusion_core::functions::{self, Args};
use n6k_fusion_core::types::Type;

/// Answered otherwise on purpose: docs/differences.md.
const DIFFERENT: &[&str] = &["upper", "lower"];

const TYPES: &[(&str, &[&str])] = &[
    ("INTEGER", &["0", "1", "-7", "2147483647"]),
    ("BIGINT", &["0", "3", "-9", "9223372036854775807"]),
    ("DOUBLE", &["0.0", "1.5", "-2.25", "1e300"]),
    ("VARCHAR", &["''", "'abc'", "'Hello World'", "'ß'"]),
    ("DATE", &["DATE '2024-02-29'", "DATE '1970-01-01'"]),
    ("BOOLEAN", &["true", "false"]),
];

/// The most rows one call is tried over.
const ROWS: usize = 64;

fn samples(sql_type: &str) -> Vec<String> {
    let (_, values) = TYPES.iter().find(|(t, _)| *t == sql_type).expect("a known type");
    values.iter().map(|v| format!("CAST({v} AS {sql_type})")).chain([format!("CAST(NULL AS {sql_type})")]).collect()
}

/// Each argument's values, crossed, numbered.
fn rows(types: &[&str]) -> Vec<String> {
    let mut rows = vec![Vec::<String>::new()];
    for t in types {
        rows = rows
            .into_iter()
            .flat_map(|row| samples(t).into_iter().map(move |v| [row.clone(), vec![v]].concat()))
            .collect();
    }
    rows.truncate(ROWS);
    rows.into_iter()
        .enumerate()
        .map(|(i, values)| format!("({})", [vec![i.to_string()], values].concat().join(", ")))
        .collect()
}

/// How `name` is called over `args`, in either's SQL.
fn call(name: &str, args: &[String]) -> String {
    match (name, args) {
        ("+" | "-" | "*" | "/" | "**" | "^@", [a, b]) => format!("({a} {name} {b})"),
        ("~~", [a, b]) => format!("({a} LIKE {b})"),
        ("@", [a]) => format!("(@{a})"),
        ("!__postfix", [a]) => format!("({a}!)"),
        ("count_star", []) => "count(*)".to_owned(),
        _ => format!("{name}({})", args.join(", ")),
    }
}

/// Over `only` of the rows, or all of them.
fn query(name: &str, types: &[&str], aggregate: bool, only: Option<usize>) -> String {
    let columns: Vec<String> = (0..types.len()).map(|i| format!("a{i}")).collect();
    let called = call(name, &columns);
    if types.is_empty() {
        return format!("SELECT CAST({called} AS VARCHAR) AS r");
    }
    let all = rows(types);
    let rows = match only {
        Some(i) => all[i..=i].to_vec(),
        None => all,
    };
    let from = format!("(VALUES {}) AS t(i, {})", rows.join(", "), columns.join(", "));
    if aggregate {
        format!("SELECT CAST({called} AS VARCHAR) AS r FROM {from}")
    } else {
        format!("SELECT CAST({called} AS VARCHAR) AS r FROM {from} ORDER BY i")
    }
}

#[derive(Debug, PartialEq)]
enum Outcome {
    /// It is not there for these types.
    Unbound,
    Failed,
    Panicked,
    Rows(Vec<Option<String>>),
}

fn in_duckdb(duckdb: &Connection, sql: &str) -> Outcome {
    let Ok(mut statement) = duckdb.prepare(sql) else { return Outcome::Unbound };
    let Ok(rows) = statement.query_map([], |row| row.get::<_, Option<String>>(0)) else { return Outcome::Failed };
    match rows.collect::<Result<Vec<_>, _>>() {
        Ok(rows) => Outcome::Rows(rows),
        Err(_) => Outcome::Failed,
    }
}

async fn in_datafusion(context: &SessionContext, sql: &str) -> Outcome {
    use futures::FutureExt;
    std::panic::AssertUnwindSafe(in_datafusion_unguarded(context, sql))
        .catch_unwind()
        .await
        .unwrap_or(Outcome::Panicked)
}

async fn in_datafusion_unguarded(context: &SessionContext, sql: &str) -> Outcome {
    use datafusion::arrow::array::{Array, AsArray};
    let state = context.state();
    let Ok(plan) = state.create_logical_plan(sql).await else { return Outcome::Unbound };
    let Ok(plan) = state.analyzer().execute_and_check(plan, state.config_options(), |_, _| {}) else {
        return Outcome::Unbound;
    };
    let Ok(plan) = n6k_fusion_executor_datafusion::functions::as_listed(plan) else { return Outcome::Unbound };
    let Ok(frame) = context.execute_logical_plan(plan).await else { return Outcome::Unbound };
    let Ok(batches) = frame.collect().await else { return Outcome::Failed };
    let mut rows = Vec::new();
    for batch in batches {
        let column = batch.column(0);
        let column = datafusion::arrow::compute::cast(column, &datafusion::arrow::datatypes::DataType::Utf8).unwrap();
        let text = column.as_string::<i32>();
        rows.extend((0..text.len()).map(|i| text.is_valid(i).then(|| text.value(i).to_owned())));
    }
    Outcome::Rows(rows)
}

fn alike(duckdb: &Outcome, datafusion: &Outcome) -> bool {
    let same = |a: &Option<String>, b: &Option<String>| match (a, b) {
        (Some(a), Some(b)) => match (a.parse::<f64>(), b.parse::<f64>()) {
            (Ok(x), Ok(y)) => x == y || (x - y).abs() <= 1e-9 * x.abs().max(1.0) || (x.is_nan() && y.is_nan()),
            _ => a == b,
        },
        (None, None) => true,
        _ => false,
    };
    match (duckdb, datafusion) {
        (Outcome::Failed, Outcome::Failed) => true,
        (Outcome::Rows(a), Outcome::Rows(b)) => a.len() == b.len() && a.iter().zip(b).all(|(a, b)| same(a, b)),
        _ => false,
    }
}

/// What each gives for `duckdb(types)` and `datafusion(types)`, compared; where both fail over all rows at once, row
/// by row. `None` if either has no such call.
async fn compare(
    context: &SessionContext,
    duckdb: &Connection,
    names: (&str, &str),
    types: &[&str],
    aggregate: bool,
) -> Option<Result<(), String>> {
    let theirs = in_datafusion(context, &query(names.1, types, aggregate, None)).await;
    let ours = in_duckdb(duckdb, &query(names.0, types, aggregate, None));
    if theirs == Outcome::Unbound || ours == Outcome::Unbound {
        return None;
    }
    let differs = |ours: &Outcome, theirs: &Outcome| format!("duckdb {ours:?}, datafusion {theirs:?}");
    if ours != Outcome::Failed || theirs != Outcome::Failed || aggregate || types.is_empty() {
        return Some(if alike(&ours, &theirs) { Ok(()) } else { Err(differs(&ours, &theirs)) });
    }
    for i in 0..rows(types).len() {
        let theirs = in_datafusion(context, &query(names.1, types, aggregate, Some(i))).await;
        let ours = in_duckdb(duckdb, &query(names.0, types, aggregate, Some(i)));
        if !alike(&ours, &theirs) {
            return Some(Err(format!("row {i}: {}", differs(&ours, &theirs))));
        }
    }
    Some(Ok(()))
}

/// On this thread: a DuckDB connection stays on the one it was opened on.
fn block_on<F: Future>(work: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(work)
}

fn context() -> SessionContext {
    SessionContext::new_with_state(n6k_fusion_executor_datafusion::state(8192).unwrap())
}

fn duckdb() -> Connection {
    Connection::open_in_memory().unwrap()
}

fn is_aggregate(context: &SessionContext, name: &str) -> bool {
    let state = context.state();
    state.aggregate_functions().values().any(|f| f.name() == name || f.aliases().iter().any(|a| a == name))
}

fn sql_type(of: &Type) -> &'static str {
    TYPES.iter().map(|(t, _)| *t).find(|t| t.parse::<Type>().as_ref() == Ok(of)).unwrap_or("")
}

#[test]
fn listed_functions_answer_as_duckdb() {
    block_on(async {
        let (context, duckdb) = (context(), duckdb());
        let mut differ = Vec::new();
        for function in functions::functions().iter().filter(|f| !f.duckdb.is_empty()) {
            if DIFFERENT.contains(&function.datafusion) {
                continue;
            }
            let Args::Of(each) = &function.args else { continue };
            for args in each {
                let types: Vec<&str> = args.iter().map(sql_type).collect();
                if types.contains(&"") {
                    continue;
                }
                let aggregate = is_aggregate(&context, function.datafusion);
                for name in function.duckdb {
                    let compared = compare(&context, &duckdb, (name, function.datafusion), &types, aggregate).await;
                    match compared {
                        Some(Ok(())) => {}
                        Some(Err(why)) => differ.push(format!("{name}({}): {why}", types.join(", "))),
                        None => differ.push(format!("{name}({}): not there in both", types.join(", "))),
                    }
                }
            }
        }
        assert!(differ.is_empty(), "{}", differ.join("\n"));
    });
}

/// `cargo test -p n6k-fusion-testing --test functions discover -- --ignored --nocapture`
#[test]
#[ignore]
fn discover() {
    block_on(async {
        let (context, duckdb) = (context(), duckdb());
        let state = context.state();
        let mut datafusion: BTreeMap<String, String> = BTreeMap::new();
        let mut name_all = |name: &str, aliases: &[String]| {
            for called in std::iter::once(name.to_owned()).chain(aliases.iter().cloned()) {
                datafusion.insert(called, name.to_owned());
            }
        };
        for f in state.scalar_functions().values() {
            name_all(f.name(), f.aliases());
        }
        for f in state.aggregate_functions().values() {
            name_all(f.name(), f.aliases());
        }
        let mut groups: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        let mut listing = duckdb
            .prepare("SELECT function_name, coalesce(alias_of, function_name) FROM duckdb_functions() WHERE function_type IN ('scalar', 'aggregate')")
            .unwrap();
        let named = listing.query_map([], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))).unwrap();
        for found in named {
            let (name, canonical) = found.unwrap();
            groups.entry(canonical).or_default().insert(name);
        }
        let types: Vec<&str> = TYPES.iter().map(|(t, _)| *t).collect();
        let mut signatures: Vec<Vec<&str>> = vec![vec![]];
        for arity in 1..=3 {
            let mut next = Vec::new();
            for before in signatures.iter().filter(|s| s.len() == arity - 1) {
                next.extend(types.iter().map(|t| [before.clone(), vec![*t]].concat()));
            }
            signatures.extend(next);
        }
        for (canonical, names) in &groups {
            let Some(runs_as) = names.iter().chain([canonical]).find_map(|n| datafusion.get(n)) else { continue };
            let aggregate = is_aggregate(&context, runs_as);
            let callable: Vec<&String> = names
                .iter()
                .filter(|n| {
                    n.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
                        || matches!(n.as_str(), "**" | "@" | "^@" | "!__postfix")
                })
                .collect();
            let Some(probe) = callable.first() else { continue };
            let mut alike_for = Vec::new();
            for signature in &signatures {
                if let Some(Ok(())) = compare(&context, &duckdb, (probe, runs_as), signature, aggregate).await {
                    alike_for.push(signature.clone());
                }
            }
            if !alike_for.is_empty() {
                let duck: Vec<String> = names.iter().map(|n| format!("{n:?}")).collect();
                let args: Vec<String> = alike_for.iter().map(|s| format!("[{}]", s.join(", "))).collect();
                println!("{runs_as}\t[{}]\t{}", duck.join(", "), args.join(" "));
            }
        }
    });
}
