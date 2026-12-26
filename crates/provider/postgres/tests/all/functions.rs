//! Functions of Postgres's own, asked of the provider alone: what it does not run is run by no one.

use n6k_fusion_protocol::provider::{ErrorKind, GrantSpec, Provider as _};
use n6k_fusion_testing::contract::Provider;
use n6k_fusion_testing::memory::{Row, everything, row};
use n6k_fusion_testing::plans::{Functions, WIDTH, cast, field, filter, literal, select, table};
use n6k_fusion_testing::run;
use n6k_fusion_testing::suite::{plan, read};

use crate::upstream::InPostgres;

async fn made(rows: &[Row]) -> InPostgres {
    let made = InPostgres::make(rows).await;
    assert_eq!(made.served.set_grants(everything()).await.unwrap(), []);
    made
}

/// A line of the list that is no function of this Postgres, or is stable or volatile and not under a heading that says so.
#[test]
fn each_listed_is_there() {
    run(async {
        let made = made(&[]).await;
        let mut heading = "";
        let mut wrong = Vec::new();
        for line in include_str!("../../src/functions.txt").lines() {
            if ["# Stable, and safe", "# Volatile, and safe", "# Immutable"].contains(&line) {
                heading = line;
            }
            if line.starts_with('#') {
                continue;
            }
            let Some((name, args)) = line.strip_suffix(')').and_then(|line| line.split_once('(')) else { continue };
            let of = if name.starts_with("aggregate ") { "a" } else { "f" };
            let name = name.trim_start_matches("aggregate ");
            let args = args.replace("BLOB", "bytea").replace("DOUBLE", "float8").replace("FLOAT", "float4");
            let args = args.replace("VARCHAR", "text").replace("DECIMAL", "numeric");
            let found = made
                .admin
                .query_opt(
                    "SELECT provolatile::text FROM pg_proc WHERE prokind::text = $2
                     AND oid = to_regprocedure('pg_catalog.' || quote_ident($1) || '(' || $3 || ')')",
                    &[&name, &of, &args],
                )
                .await
                .unwrap();
            let kind = match heading {
                "# Stable, and safe" => "s",
                "# Volatile, and safe" => "v",
                _ => "i",
            };
            if found.is_none_or(|row| row.get::<_, String>(0) != kind) {
                wrong.push(line);
            }
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
    });
}

#[test]
fn its_own_run_in_it() {
    run(async {
        // Of UTC, whatever the session's time zone: midnight there is midnight here in few.
        let held = [row(1, "2024-01-30 12:00:00Z", 4.0, "x"), row(2, "2024-02-10 12:00:00Z", 9.0, "y")];
        let made = made(&held).await;
        let mut functions = Functions::default();
        let at = cast(field(1), "timestampTz");
        let month = functions.call("date_part", "fp64", &[literal("string", "month"), at.clone()]);
        let start = functions.call("date_trunc", "timestampTz", &[literal("string", "month"), at]);
        let start_hour = functions.call("date_part", "fp64", &[literal("string", "hour"), start]);
        let is_february = functions.call("equal", "bool", &[month, literal("fp64", 2.0)]);
        let odd = functions.call("modulus", "i64", &[field(0), literal("i64", "2")]);
        let root = functions.call("sqrt", "fp64", &[field(2)]);
        let joined = functions.call("str_concat", "string", &[field(3), field(3)]);
        let hour = cast(cast(start_hour, "i64"), "string");
        let of = select(filter(table(&["main", "items"]), is_february), WIDTH, &[odd, hour, root, joined]);
        let found = read(&*made.served, plan(of, WIDTH, &functions)).await.unwrap();
        assert_eq!(found, [row(0, "0", 3.0, "yy")]);
    });
}

#[test]
fn unsafe_ones_do_not_run_in_it() {
    run(async {
        let made = made(&[row(1, "main.hidden", 1.0, "x")]).await;
        for name in [
            "current_setting",
            "nextval",
            "pg_read_file",
            "pg_sleep",
            "query_to_xml",
            "set_config",
            "table_to_xml",
            "version",
        ] {
            let mut functions = Functions::default();
            let called = functions.call(name, "string", &[field(1)]);
            let refused = plan(select(table(&["main", "items"]), WIDTH, &[called]), 1, &functions);
            let error = read(&*made.served, refused).await.unwrap_err();
            assert_eq!(error.kind, ErrorKind::NotImplemented, "{name}: {error}");
            assert!(error.message.contains(name), "{name}: {error}");
        }
    });
}

/// `chr` fails on a number below 0, which the grant hides.
#[test]
fn one_does_not_fail_on_a_hidden_row() {
    run(async {
        let made = made(&[row(1, "a", 4.0, "x"), row(-1, "hidden", 1.0, "y")]).await;
        let mut functions = Functions::default();
        let letter = functions.call("chr", "string", &[cast(field(0), "i32")]);
        let is_other = functions.call("not_equal", "bool", &[letter, literal("string", "a")]);
        let others = plan(filter(table(&["main", "items"]), is_other), WIDTH, &functions);
        for (visible, fails) in [(None, true), (Some("cat = 'x'"), false)] {
            let grants = vec![GrantSpec::new("main", "items", "select", visible)];
            assert_eq!(made.served.set_grants(grants).await.unwrap(), []);
            assert_eq!(read(&*made.served, others.clone()).await.is_err(), fails, "{visible:?}");
        }
    });
}
