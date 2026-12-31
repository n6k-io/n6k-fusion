mod tsql;

use std::collections::HashMap;
use std::convert::Infallible;

use arrow::array::ArrayRef;
use n6k_fusion_common::types::{self, Columns, Float, Int, Type};
use n6k_fusion_common::typing::{Column, Compare, Expr, Is, Join, Node, Relation, Side};
use n6k_fusion_protocol::provider::{Error, ErrorKind, GrantSpec};
use sqlparser::dialect::{DatabricksDialect, Dialect as Words, DuckDbDialect};
use sqlparser::tokenizer::TokenWithSpan;

use crate::relation::Renderer;
use crate::{Called, Dialect, Filter, Granting, Grants, Params, Served, Table, Tables, Tried, fit, trials};

const BIGINT: Type = Type::Int(Int::I64);

#[derive(Clone)]
struct Own(&'static str);

impl Served for Own {
    fn name(&self) -> &str {
        self.0
    }

    fn is_supported(&self) -> bool {
        true
    }
}

/// With `PLAIN`, as most databases are; without, as one that lacks all a `Dialect` may.
struct Of<const PLAIN: bool>;

impl<const PLAIN: bool> Dialect for Of<PLAIN> {
    type Column = Own;
    const NAME: &'static str = "test";
    const FENCES: bool = PLAIN;
    const IN_SUBQUERY: bool = PLAIN;
    const UNORDERED_NUMBERS: bool = PLAIN;

    fn words() -> &'static dyn Words {
        if PLAIN { &DuckDbDialect {} } else { &DatabricksDialect {} }
    }

    fn check_filter(words: &[TokenWithSpan]) -> Result<(), String> {
        if PLAIN || words.len() < 9 { Ok(()) } else { Err("it is too long".to_owned()) }
    }

    fn quoted(name: &str) -> String {
        if PLAIN { crate::quoted(name) } else { format!("`{}`", name.replace('`', "``")) }
    }

    fn served(columns: &[Own]) -> Columns {
        Columns::new(columns.iter().map(|column| types::Column::new(column.0, BIGINT, true)).collect())
    }

    fn parameter(n: usize) -> String {
        format!("${n}")
    }

    fn constant(_: &ArrayRef, _: &Type) -> Result<String, Error> {
        Ok("1".to_owned())
    }

    fn null(_: &Type) -> String {
        "NULL".to_owned()
    }

    fn cast(value: &str, _: &Type, to: &Type) -> Result<String, Error> {
        Ok(format!("CAST({value} AS {to})"))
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

    fn like(_: &str, _: &str, _: bool) -> Option<String> {
        None
    }

    fn fails(why: &str, _: &str) -> Option<String> {
        Some(format!("error('{why}')"))
    }

    fn null_or_empty(column: &str) -> String {
        column.to_owned()
    }

    fn served_column(row: &str, column: &Own) -> String {
        format!("{row}.{}", Self::quoted(column.0))
    }

    fn row_id(row: &str) -> String {
        format!("{row}.rowid")
    }

    fn assigned(value: &str, _: &Own) -> String {
        value.to_owned()
    }
}

type Plain = Of<true>;
type Odd = Of<false>;

fn items() -> Relation {
    let node = Node::Table { schema: "main".to_owned(), name: "items".to_owned(), columns: vec!["id".to_owned()] };
    Relation { columns: vec![Column::new("id", BIGINT)], node }
}

fn granted(filter: Option<&str>) -> Grants {
    let table = n6k_fusion_protocol::provider::Table {
        catalog: None,
        schema: "main".to_owned(),
        name: "items".to_owned(),
        columns: Plain::served(&[Own("id")]).arrow().clone(),
        primary_keys: Vec::new(),
        unique_keys: Vec::new(),
        row_ids: false,
        verbs: vec!["select".to_owned()],
        reading_can_fail: false,
        refused: Vec::new(),
        comment: None,
        column_comments: std::collections::BTreeMap::new(),
    };
    let key = |text: &str| ("main".to_owned(), "items".to_owned(), text.to_owned());
    let tried: Tried = filter.iter().map(|text| (key(text), Filter::read_generic(text))).collect();
    let (grants, problems) = fit(&[table], &[], vec![GrantSpec::new("main", "items", "select", filter)], &[], &tried);
    assert_eq!(problems, []);
    grants
}

fn written<D: Dialect<Column = Own>>(relation: &Relation, filter: Option<&str>) -> Result<String, Error> {
    let table = Table { columns: vec![Own("id")], row_ids: false };
    let tables: Tables<Own> = HashMap::from([(("main".to_owned(), "items".to_owned()), table)]);
    let granting = Granting::<D> { tables: &tables, grants: &granted(filter) };
    let mut params = Params::<Infallible>::default();
    Renderer::new(&granting, &mut params, relation.can_fail()).relation(relation)
}

fn joined(kind: Join, how: Compare) -> Relation {
    let column = |at| Expr::new(BIGINT, Is::Column(at));
    let on = Expr::new(Type::Boolean, Is::Compare(how, Box::new([column(0), column(1)])));
    let columns = vec![Column::new("id", BIGINT), Column::new("other", Type::Boolean)];
    let node = Node::Join { kind, left: Box::new(items()), right: Box::new(items()), on: Some(on) };
    Relation { columns, node }
}

fn projected(expr: Expr) -> Relation {
    let columns = vec![Column::new("x", expr.of.clone())];
    Relation { columns, node: Node::Project { input: Box::new(items()), exprs: vec![expr] } }
}

fn failing() -> Relation {
    let id = Box::new(Expr::new(BIGINT, Is::Column(0)));
    projected(Expr::new(Type::Int(Int::I8), Is::Cast(id)))
}

fn refused(of: Result<String, Error>) {
    let error = of.unwrap_err();
    assert_eq!(error.kind, ErrorKind::NotImplemented, "{}", error.message);
}

#[test]
fn names_are_quoted_as_the_dialect_does() {
    let kinds = [Join::Inner, Join::Semi(Side::Left), Join::Anti(Side::Right), Join::Mark(Side::Left)];
    for kind in kinds {
        let relation = joined(kind, Compare::NotDistinct);
        let (plain, odd) = (written::<Plain>(&relation, None).unwrap(), written::<Odd>(&relation, None).unwrap());
        assert!(plain.contains('"') && !odd.contains('"'), "{odd}");
        assert_eq!(plain.replace('"', "`"), odd);
    }
    let rows = Relation { columns: vec![Column::new("x", BIGINT)], node: Node::Values(Vec::new()) };
    assert_eq!(written::<Odd>(&rows, None).unwrap(), "SELECT NULL AS `c0` FROM (VALUES (1)) AS `q1`(`n`) WHERE FALSE");
}

#[test]
fn single_join_is_written_as_it_was() {
    let sql = written::<Plain>(&joined(Join::Single { any: true }, Compare::Equal), None).unwrap();
    let left = r#"SELECT n6k_row."id" AS "c0" FROM "main"."items" AS n6k_row"#;
    let expected = format!(
        r#"SELECT "q4"."c0" AS "c0", "q4"."c1" AS "c1" FROM (SELECT "q2"."c0" AS "c0", "q3"."c0" AS "c1", row_number() OVER (PARTITION BY "q2"."n") AS "k" FROM (SELECT "q1"."c0" AS "c0", row_number() OVER () AS "n" FROM ({left}) AS "q1") AS "q2" LEFT JOIN ({left}) AS "q3" ON ("q2"."c0" = "q3"."c0")) AS "q4" WHERE "q4"."k" = 1"#
    );
    assert_eq!(sql, expected);
    refused(written::<Odd>(&joined(Join::Single { any: true }, Compare::Equal), None));
}

#[test]
fn a_mark_that_may_be_null_needs_an_in() {
    for how in [Compare::Equal, Compare::Less] {
        assert!(written::<Plain>(&joined(Join::Mark(Side::Left), how), None).is_ok());
        refused(written::<Odd>(&joined(Join::Mark(Side::Left), how), None));
        assert!(written::<Odd>(&joined(Join::Semi(Side::Left), how), None).is_ok());
    }
}

#[test]
fn an_in_of_a_subquery_needs_an_in() {
    let value = Box::new(Expr::new(BIGINT, Is::Column(0)));
    let within = projected(Expr::new(Type::Boolean, Is::Within { value, among: Box::new(items()) }));
    assert!(written::<Plain>(&within, None).unwrap().contains(" IN (SELECT "));
    refused(written::<Odd>(&within, None));
}

#[test]
fn what_can_fail_needs_a_fence_only_over_hidden_rows() {
    assert!(written::<Plain>(&failing(), Some("id > 1")).unwrap().contains("(id > 1\n) OFFSET 0"));
    refused(written::<Odd>(&failing(), Some("id > 1")));
    assert!(written::<Odd>(&failing(), None).is_ok());
    assert!(written::<Odd>(&items(), Some("id > 1")).is_ok());
    let nearest = Is::Cast(Box::new(Expr::new(BIGINT, Is::Column(0))));
    assert!(written::<Odd>(&projected(Expr::new(Type::Float(Float::F64), nearest)), Some("id > 1")).is_ok());
}

#[test]
fn a_dialect_refuses_a_filter_and_quotes_its_trial() {
    assert!(Filter::read::<Odd>("id = 1").is_ok());
    assert!(Filter::read::<Plain>("id = 1 AND id = 2").is_ok());
    assert_eq!(Filter::read::<Odd>("id = 1 AND id = 2").unwrap_err(), "it is too long");
    let table = |name: &str| n6k_fusion_protocol::provider::Table {
        catalog: None,
        schema: "a`b".to_owned(),
        name: name.to_owned(),
        columns: Plain::served(&[]).arrow().clone(),
        primary_keys: Vec::new(),
        unique_keys: Vec::new(),
        row_ids: false,
        verbs: Vec::new(),
        reading_can_fail: false,
        refused: Vec::new(),
        comment: None,
        column_comments: std::collections::BTreeMap::new(),
    };
    let (trials, _) = trials::<Odd>(&[GrantSpec::new("a`b", "t", "select", Some("id = 1"))], &[table("t")]);
    assert_eq!(trials[0].sql, "SELECT 1 FROM `a``b`.`t` AS n6k_row WHERE (id = 1\n)");
}
