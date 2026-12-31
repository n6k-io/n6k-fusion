//! A dialect that lacks what T-SQL does. Each statement expected here has been run by SQL Server 2022.

use super::*;
use arrow::array::{BooleanArray, Int64Array, StringArray};
use n6k_fusion_common::typing::{Aggregate, Bound, Key, Set, Window};
use sqlparser::dialect::MsSqlDialect;
use std::sync::Arc;

struct Tsql;

impl Dialect for Tsql {
    type Column = Own;
    const NAME: &'static str = "test";
    const FENCES: bool = false;
    const UNORDERED_NUMBERS: bool = false;
    const BIT: Option<&'static str> = Some("bit");
    const ORDINALS: bool = false;
    const FILTERS: bool = false;
    const SORTED_AGGREGATES: bool = false;
    const SET_ALL: bool = false;
    const NESTS: bool = false;
    const UNNAMED: bool = false;
    const CONSTANT_KEYS: bool = false;
    const BARE_WINDOWS: bool = false;

    fn words() -> &'static dyn Words {
        &MsSqlDialect {}
    }

    fn served(columns: &[Own]) -> Columns {
        Plain::served(columns)
    }

    fn parameter(n: usize) -> String {
        format!("@P{n}")
    }

    fn constant(value: &ArrayRef, of: &Type) -> Result<String, Error> {
        let said = arrow::util::display::array_value_to_string(value, 0).unwrap();
        Ok(match of {
            Type::Text => format!("(N'{said}' COLLATE Latin1_General_100_BIN2)"),
            Type::Boolean => format!("CAST('{said}' AS bit)"),
            _ => format!("CAST({said} AS bigint)"),
        })
    }

    fn null(of: &Type) -> String {
        format!("CAST(NULL AS {})", if *of == Type::Boolean { "bit" } else { "bigint" })
    }

    fn cast(value: &str, _: &Type, _: &Type) -> Result<String, Error> {
        Ok(format!("CAST({value} AS bigint)"))
    }

    fn cast_at_source(column: &str, _: &Type) -> Result<String, Error> {
        Ok(column.to_owned())
    }

    fn call(_: &str, _: &[Type], _: &[String]) -> Option<String> {
        None
    }

    fn over_rows(_: &str, _: &[Type], args: &[String]) -> Option<Called> {
        Called::plain(args)
    }

    fn named(name: &str) -> &str {
        if name == "count" { "count_big" } else { name }
    }

    fn like(_: &str, _: &str, _: bool) -> Option<String> {
        None
    }

    fn fails(_: &str, _: &str) -> Option<String> {
        None
    }

    fn null_or_empty(column: &str) -> String {
        column.to_owned()
    }

    fn served_column(row: &str, column: &Own) -> String {
        let read = format!("{row}.{}", Self::quoted(column.0));
        if column.0 == "name" { format!("({read} COLLATE Latin1_General_100_BIN2)") } else { read }
    }

    fn row_id(_: &str) -> String {
        "NULL".to_owned()
    }

    fn assigned(value: &str, _: &Own) -> String {
        value.to_owned()
    }

    fn pads(of: &Type) -> bool {
        *of == Type::Text
    }

    fn sorts(of: &Type) -> bool {
        *of != Type::Text
    }

    fn compare(how: Compare, left: &str, right: &str, of: [&Type; 2]) -> String {
        if of[0] != &Type::Text {
            return <Plain as Dialect>::compare(how, left, right, of);
        }
        let equal = format!("({left} = {right} AND DATALENGTH({left}) = DATALENGTH({right}))");
        if how == Compare::Equal { equal } else { format!("(NOT {equal})") }
    }

    fn group_keys(key: &str, of: &Type) -> Vec<String> {
        let length = (*of == Type::Text).then(|| format!("DATALENGTH({key})"));
        std::iter::once(key.to_owned()).chain(length).collect()
    }

    fn limit(count: Option<u64>, skip: u64, is_ordered: bool) -> Option<String> {
        let order = if is_ordered { "" } else { " ORDER BY (SELECT NULL)" };
        match count {
            Some(0) => None,
            Some(count) => Some(format!("{order} OFFSET {skip} ROWS FETCH NEXT {count} ROWS ONLY")),
            None => Some(format!("{order} OFFSET {skip} ROWS")),
        }
    }

    fn once() -> &'static str {
        ""
    }

    fn sort_key(expr: &str, descending: bool, nulls_first: bool) -> String {
        let (null, other) = if nulls_first { (0, 1) } else { (1, 0) };
        let direction = if descending { "DESC" } else { "ASC" };
        format!("CASE WHEN {expr} IS NULL THEN {null} ELSE {other} END, {expr} {direction}")
    }
}

const ID: usize = 0;
const NAME: usize = 1;
const FLAG: usize = 2;
const T: &str = r#"(SELECT n6k_row."id" AS "c0", (n6k_row."name" COLLATE Latin1_General_100_BIN2) AS "c1", n6k_row."flag" AS "c2" FROM "main"."items" AS n6k_row) AS "q1""#;
const A: &str = "(N'a' COLLATE Latin1_General_100_BIN2)";

fn t() -> Relation {
    let names = ["id", "name", "flag"];
    let columns = names.iter().zip([BIGINT, Type::Text, Type::Boolean]).map(|(name, of)| Column::new(*name, of));
    let node =
        Node::Table { schema: "main".to_owned(), name: "items".to_owned(), columns: names.map(str::to_owned).to_vec() };
    Relation { columns: columns.collect(), node }
}

fn of(at: usize) -> Expr {
    Expr::new(t().columns[at].of.clone(), Is::Column(at))
}

fn number(n: i64) -> Expr {
    Expr::new(BIGINT, Is::Constant(Arc::new(Int64Array::from(vec![n]))))
}

fn text(text: &str) -> Expr {
    Expr::new(Type::Text, Is::Constant(Arc::new(StringArray::from(vec![text]))))
}

fn is(is: Is) -> Expr {
    Expr::new(Type::Boolean, is)
}

fn compared(how: Compare, left: Expr, right: Expr) -> Expr {
    is(Is::Compare(how, Box::new([left, right])))
}

fn over(columns: &[Type], node: Node) -> Relation {
    Relation { columns: columns.iter().map(|of| Column::new("x", of.clone())).collect(), node }
}

fn project(expr: Expr) -> Relation {
    over(std::slice::from_ref(&expr.of), Node::Project { input: Box::new(t()), exprs: vec![expr.clone()] })
}

fn filter(condition: Expr) -> Relation {
    Relation { node: Node::Filter { input: Box::new(t()), condition }, ..t() }
}

fn sort(input: Relation, exprs: &[Expr]) -> Relation {
    Relation { columns: input.columns.clone(), node: Node::Sort { input: Box::new(input), keys: keys(exprs) } }
}

fn fetch(input: Relation, count: Option<u64>, skip: u64) -> Relation {
    Relation { columns: input.columns.clone(), node: Node::Fetch { input: Box::new(input), count, skip } }
}

fn keys(exprs: &[Expr]) -> Vec<Key> {
    exprs.iter().map(|expr| Key { expr: expr.clone(), descending: false, nulls_first: false }).collect()
}

fn aggregate(name: &str, args: &[Expr]) -> Aggregate {
    Aggregate { name: name.to_owned(), args: args.to_vec(), distinct: false, filter: None, sorts: Vec::new() }
}

fn measured(group: &[Expr], call: Aggregate) -> Relation {
    let measure = Expr::new(BIGINT, Is::Aggregate(Box::new(call)));
    let columns: Vec<Type> = group.iter().map(|key| key.of.clone()).chain([BIGINT]).collect();
    over(&columns, Node::Aggregate { input: Box::new(t()), keys: group.to_vec(), measures: vec![measure] })
}

fn windowed(name: &str, args: &[Expr], partitions: &[Expr], sorts: &[Expr], frame: (bool, Bound, Bound)) -> Relation {
    let (by_rows, lower, upper) = frame;
    let (args, partitions, sorts) = (args.to_vec(), partitions.to_vec(), keys(sorts));
    let call = Window { name: name.to_owned(), args, distinct: false, partitions, sorts, by_rows, lower, upper };
    project(Expr::new(BIGINT, Is::Window(Box::new(call))))
}

const ALL: (bool, Bound, Bound) = (true, Bound::First, Bound::Last);
const SO_FAR: (bool, Bound, Bound) = (false, Bound::First, Bound::Current);

fn sql(relation: &Relation) -> Result<String, Error> {
    let columns = ["id", "name", "flag"].map(Own).to_vec();
    let table = Table { columns, row_ids: false };
    let tables: Tables<Own> = HashMap::from([(("main".to_owned(), "items".to_owned()), table)]);
    let granting = Granting::<Tsql> { tables: &tables, grants: &granted(None) };
    let mut params = Params::<Infallible>::default();
    Renderer::new(&granting, &mut params, relation.can_fail()).relation(relation)
}

#[track_caller]
fn gives(relation: &Relation, expected: &str) {
    let said = sql(relation).unwrap();
    println!("RUN {said}");
    assert_eq!(said, expected.replace("{T}", T).replace("{A}", A));
}

#[test]
fn a_condition_is_a_value_only_as_a_bit() {
    let more = || compared(Compare::Greater, of(ID), number(1));
    let more_sql = r#"("q1"."c0" > CAST(1 AS bigint))"#;
    let bit = format!("CAST(CASE WHEN {more_sql} THEN 1 WHEN NOT {more_sql} THEN 0 END AS bit)");
    gives(&project(more()), &format!(r#"SELECT {bit} AS "c0" FROM {{T}}"#));
    let none = is(Is::IsNull(Box::new(of(ID))));
    gives(
        &project(none.clone()),
        r#"SELECT CAST(CASE WHEN ("q1"."c0" IS NULL) THEN 1 ELSE 0 END AS bit) AS "c0" FROM {T}"#,
    );
    let all = r#"SELECT "q1"."c0" AS "c0", "q1"."c1" AS "c1", "q1"."c2" AS "c2" FROM {T} WHERE "#;
    gives(&filter(more()), &format!("{all}{more_sql}"));
    gives(&filter(of(FLAG)), &format!(r#"{all}("q1"."c2" = 1)"#));
    let either = is(Is::Or(vec![is(Is::Not(Box::new(of(FLAG)))), none]));
    gives(&filter(either), &format!(r#"{all}((NOT ("q1"."c2" = 1)) OR ("q1"."c0" IS NULL))"#));
    gives(&filter(compared(Compare::Equal, of(FLAG), more())), &format!(r#"{all}("q1"."c2" = {bit})"#));
    let case = Is::Case { whens: vec![(of(FLAG), more())], otherwise: None };
    gives(&filter(is(case)), &format!(r#"{all}((CASE WHEN ("q1"."c2" = 1) THEN {bit} END) = 1)"#));
}

#[test]
fn a_boolean_constant_is_a_condition_once_compared() {
    let truth = is(Is::Constant(Arc::new(BooleanArray::from(vec![true]))));
    let all = r#"SELECT "q1"."c0" AS "c0", "q1"."c1" AS "c1", "q1"."c2" AS "c2" FROM {T} WHERE "#;
    gives(&filter(truth), &format!("{all}(CAST('true' AS bit) = 1)"));
    let never = Is::In { value: Box::new(of(ID)), among: Vec::new() };
    gives(&filter(is(never)), &format!("{all}(1 = 0)"));
    gives(
        &over(&[BIGINT], Node::Values(Vec::new())),
        r#"SELECT CAST(NULL AS bigint) AS "c0" FROM (VALUES (1)) AS "q1"("n") WHERE (1 = 0)"#,
    );
    let node = Node::Join { kind: Join::Inner, left: Box::new(items()), right: Box::new(items()), on: None };
    let side = r#"(SELECT n6k_row."id" AS "c0" FROM "main"."items" AS n6k_row)"#;
    gives(
        &over(&[BIGINT, BIGINT], node),
        &format!(
            r#"SELECT "q1"."c0" AS "c0", "q2"."c0" AS "c1" FROM {side} AS "q1" INNER JOIN {side} AS "q2" ON (1 = 1)"#
        ),
    );
}

#[test]
fn a_mark_is_a_bit() {
    let side = r#"(SELECT n6k_row."id" AS "c0" FROM "main"."items" AS n6k_row)"#;
    let same = joined(Join::Mark(Side::Left), Compare::NotDistinct);
    let exists = format!(r#"(EXISTS (SELECT 1 FROM {side} AS "q2" WHERE ("q1"."c0" IS NOT DISTINCT FROM "q2"."c0")))"#);
    gives(
        &same,
        &format!(
            r#"SELECT "q1"."c0" AS "c0", CAST(CASE WHEN {exists} THEN 1 ELSE 0 END AS bit) AS "c1" FROM {side} AS "q1""#
        ),
    );
    for (how, meets) in [
        (Compare::Equal, format!(r#""q1"."c0" IN (SELECT "q2"."c0" FROM {side} AS "q2")"#)),
        (
            Compare::Less,
            format!(
                r#"1 = ANY (SELECT CAST(CASE WHEN ("q1"."c0" < "q2"."c0") THEN 1 WHEN NOT ("q1"."c0" < "q2"."c0") THEN 0 END AS bit) FROM {side} AS "q2")"#
            ),
        ),
    ] {
        let bit = format!("CAST(CASE WHEN ({meets}) THEN 1 WHEN NOT ({meets}) THEN 0 END AS bit)");
        gives(
            &joined(Join::Mark(Side::Left), how),
            &format!(r#"SELECT "q1"."c0" AS "c0", {bit} AS "c1" FROM {side} AS "q1""#),
        );
    }
}

#[test]
fn text_is_equal_only_at_its_length() {
    let all = r#"SELECT "q1"."c0" AS "c0", "q1"."c1" AS "c1", "q1"."c2" AS "c2" FROM {T} WHERE "#;
    let equal = |right: &str| format!(r#"("q1"."c1" = {right} AND DATALENGTH("q1"."c1") = DATALENGTH({right}))"#);
    gives(&filter(compared(Compare::Equal, of(NAME), text("a"))), &format!("{all}{}", equal(A)));
    let among = Is::In { value: Box::new(of(NAME)), among: vec![text("a"), text("b")] };
    let b = A.replace("N'a'", "N'b'");
    gives(&filter(is(among)), &format!("{all}({} OR {})", equal(A), equal(&b)));
    let among = Is::In { value: Box::new(of(ID)), among: vec![number(1), number(2)] };
    gives(&filter(is(among)), &format!(r#"{all}("q1"."c0" IN (CAST(1 AS bigint), CAST(2 AS bigint)))"#));

    let names = project(of(NAME));
    let within = Is::Within { value: Box::new(of(NAME)), among: Box::new(names.clone()) };
    refused(sql(&filter(is(within))));
    let on = compared(Compare::Equal, Expr::new(Type::Text, Is::Column(0)), Expr::new(Type::Text, Is::Column(1)));
    let sides = || (Box::new(names.clone()), Box::new(names.clone()));
    let (left, right) = sides();
    let mark = Node::Join { kind: Join::Mark(Side::Left), left, right, on: Some(on) };
    let mark = sql(&over(&[Type::Text, Type::Boolean], mark)).unwrap();
    println!("RUN {mark}");
    assert!(mark.contains("1 = ANY (SELECT ") && mark.contains("DATALENGTH") && !mark.contains(" IN ("), "{mark}");
}

#[test]
fn text_is_not_sorted_nor_told_apart() {
    refused(sql(&sort(t(), &[of(NAME)])));
    refused(sql(&filter(compared(Compare::Less, of(NAME), text("a")))));
    refused(sql(&windowed("row_number", &[], &[], &[of(NAME)], ALL)));
    refused(sql(&measured(&[], Aggregate { distinct: true, ..aggregate("count", &[of(NAME)]) })));
    gives(
        &measured(&[], Aggregate { distinct: true, ..aggregate("count", &[of(ID)]) }),
        r#"SELECT count_big(DISTINCT "q1"."c0") AS "c0" FROM {T}"#,
    );
    let set = |of, all, expr: Expr| {
        let inputs = vec![project(expr.clone()), project(expr.clone())];
        over(&[expr.of], Node::Set { of, all, inputs })
    };
    refused(sql(&set(Set::Union, false, of(NAME))));
    refused(sql(&set(Set::Except, true, of(ID))));
    refused(sql(&set(Set::Intersect, true, of(ID))));
    for (kind, all, expr) in [(Set::Union, true, of(NAME)), (Set::Union, false, of(ID)), (Set::Except, false, of(ID))] {
        println!("RUN {}", sql(&set(kind, all, expr)).unwrap());
    }
}

#[test]
fn groups_are_by_columns_of_a_query_within() {
    let more = compared(Compare::Greater, of(ID), number(1));
    let bit = r#"CAST(CASE WHEN ("q1"."c0" > CAST(1 AS bigint)) THEN 1 WHEN NOT ("q1"."c0" > CAST(1 AS bigint)) THEN 0 END AS bit)"#;
    gives(
        &measured(&[more, of(NAME), number(7)], aggregate("sum", &[of(ID)])),
        &format!(
            r#"SELECT "q2"."c0" AS "c0", "q2"."c1" AS "c1", "q2"."c2" AS "c2", sum("q2"."c3") AS "c3" FROM (SELECT {bit} AS "c0", "q1"."c1" AS "c1", CAST(7 AS bigint) AS "c2", "q1"."c0" AS "c3", "q1"."c1" AS "c4", "q1"."c2" AS "c5" FROM {{T}}) AS "q2" GROUP BY "q2"."c0", "q2"."c1", DATALENGTH("q2"."c1"), "q2"."c2""#
        ),
    );
}

#[test]
fn a_filter_of_an_aggregate_is_a_case() {
    let filtered = |call| measured(&[], Aggregate { filter: Some(of(FLAG)), ..call });
    gives(
        &filtered(aggregate("sum", &[of(ID)])),
        r#"SELECT sum(CASE WHEN ("q1"."c2" = 1) THEN "q1"."c0" END) AS "c0" FROM {T}"#,
    );
    gives(
        &filtered(aggregate("count", &[])),
        r#"SELECT count_big(CASE WHEN ("q1"."c2" = 1) THEN 1 END) AS "c0" FROM {T}"#,
    );
    gives(&measured(&[], aggregate("count", &[])), r#"SELECT count_big(*) AS "c0" FROM {T}"#);
    refused(sql(&measured(&[], Aggregate { sorts: keys(&[of(ID)]), ..aggregate("sum", &[of(ID)]) })));
}

#[test]
fn windows_have_an_order_and_a_frame_only_where_they_take_one() {
    let by_id = r#"ORDER BY CASE WHEN "q1"."c0" IS NULL THEN 1 ELSE 0 END, "q1"."c0" ASC"#;
    let so_far = "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW";
    let whole = "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING";
    let nothing = "ORDER BY (SELECT NULL)";
    for (relation, over) in [
        (windowed("row_number", &[], &[], &[of(ID)], SO_FAR), format!("row_number() OVER ({by_id})")),
        (windowed("row_number", &[], &[], &[], ALL), format!("row_number() OVER ({nothing})")),
        (windowed("lag", &[of(ID)], &[], &[of(ID)], ALL), format!(r#"lag("q1"."c0") OVER ({by_id})"#)),
        (windowed("sum", &[of(ID)], &[], &[of(ID)], SO_FAR), format!(r#"sum("q1"."c0") OVER ({by_id} {so_far})"#)),
        (
            windowed("sum", &[of(ID)], &[of(NAME)], &[], ALL),
            format!(r#"sum("q1"."c0") OVER (PARTITION BY "q1"."c1", DATALENGTH("q1"."c1") {nothing} {whole})"#),
        ),
        (
            windowed("first_value", &[of(ID)], &[], &[number(1)], SO_FAR),
            format!(r#"first_value("q1"."c0") OVER ({nothing} {so_far})"#),
        ),
    ] {
        gives(&relation, &format!(r#"SELECT {over} AS "c0" FROM {{T}}"#));
    }
    refused(sql(&windowed("sum", &[of(ID)], &[], &[of(ID)], (false, Bound::Preceding(1), Bound::Current))));
    let rows = windowed("sum", &[of(ID)], &[], &[of(ID)], (true, Bound::Preceding(1), Bound::Current));
    println!("RUN {}", sql(&rows).unwrap());
}

#[test]
fn a_key_that_sorts_nothing_is_left_out() {
    let all = r#"SELECT "q1"."c0" AS "c0", "q1"."c1" AS "c1", "q1"."c2" AS "c2" FROM {T}"#;
    let by_id = r#" ORDER BY CASE WHEN "q1"."c0" IS NULL THEN 1 ELSE 0 END, "q1"."c0" ASC"#;
    let seven = Expr::new(BIGINT, Is::Cast(Box::new(number(7))));
    gives(&sort(t(), &[seven.clone(), of(ID), text("x"), of(ID)]), &format!("{all}{by_id}"));
    gives(&sort(t(), std::slice::from_ref(&seven)), all);
    let first = " OFFSET 0 ROWS FETCH NEXT 2 ROWS ONLY";
    gives(&fetch(sort(t(), &[of(ID)]), Some(2), 0), &format!("{all}{by_id}{first}"));
    gives(&fetch(sort(t(), &[seven]), Some(2), 0), &format!("{all} ORDER BY (SELECT NULL){first}"));
    gives(&fetch(t(), None, 3), &format!("{all} ORDER BY (SELECT NULL) OFFSET 3 ROWS"));
    gives(&fetch(sort(t(), &[of(ID)]), Some(0), 3), &format!("{all} WHERE (1 = 0)"));
}

#[test]
fn what_is_within_is_not_sorted_nor_has_a_with() {
    let outside = |input: Relation| over(&[BIGINT], Node::Project { input: Box::new(input), exprs: vec![of(ID)] });
    refused(sql(&outside(sort(t(), &[of(ID)]))));
    println!("RUN {}", sql(&outside(fetch(sort(t(), &[of(ID)]), Some(2), 0))).unwrap());
    let with =
        |number, body| Relation { node: Node::With { number, definition: Box::new(t()), body: Box::new(body) }, ..t() };
    let cte = |number| Relation { node: Node::Cte(number), ..t() };
    println!("RUN {}", sql(&with(1, cte(1))).unwrap());
    refused(sql(&with(1, with(2, cte(1)))));
    refused(sql(&outside(with(1, cte(1)))));
    refused(sql(&joined(Join::Single { any: true }, Compare::Equal)));
}

#[test]
fn a_query_within_names_its_columns() {
    let none = || over(&[], Node::Project { input: Box::new(t()), exprs: Vec::new() });
    let one = over(&[BIGINT], Node::Project { input: Box::new(none()), exprs: vec![number(1)] });
    gives(&one, r#"SELECT CAST(1 AS bigint) AS "c0" FROM (SELECT NULL AS "c0" FROM {T}) AS "q2""#);
    let counted = over(&[], Node::Aggregate { input: Box::new(t()), keys: Vec::new(), measures: Vec::new() });
    let one = over(&[BIGINT], Node::Project { input: Box::new(counted), exprs: vec![number(1)] });
    println!("RUN {}", sql(&one).unwrap());
    let one = over(
        &[BIGINT],
        Node::Project { input: Box::new(over(&[], Node::Values(vec![vec![]; 2]))), exprs: vec![number(1)] },
    );
    println!("RUN {}", sql(&one).unwrap());
}

/// Each of these is written twice where it is used.
#[test]
fn nested_conditions_do_not_grow_without_end() {
    let mut nested = compared(Compare::Equal, of(FLAG), of(FLAG));
    for _ in 0..100 {
        nested = compared(Compare::Equal, nested, of(FLAG));
    }
    refused(sql(&filter(nested)));
    let mut nested = of(NAME);
    for _ in 0..100 {
        let when = compared(Compare::Equal, nested, text("a"));
        nested = Expr::new(Type::Text, Is::Case { whens: vec![(when, of(NAME))], otherwise: None });
    }
    refused(sql(&project(nested)));
}
