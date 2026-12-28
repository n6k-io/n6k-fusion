//! What is compared, joined or put in one column is made one type here, before DataFusion would choose: its own choices
//! can change a value, as `BIGINT` beside `DOUBLE` does.

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{Column, DFSchema, ScalarValue};
use datafusion::error::Result;
use datafusion::logical_expr::expr::{InList, InSubquery};
use datafusion::logical_expr::{
    Between, BinaryExpr, Case, Cast, Distinct, Expr, ExprSchemable, Join, LogicalPlan, Operator, Projection, Subquery,
    TryCast, Union,
};

use crate::error::external;
use crate::own::Own;
use crate::types::{InExpr, Type, TypeError, rounded};

/// One of those that are to be of one type.
enum Part {
    Null,
    Constant(ScalarValue, Type),
    Of(Type),
}

/// `None` for a type that is not supported: what DataFusion works out on the way may have one.
fn part(expr: &Expr, schema: &DFSchema) -> Option<Part> {
    if let Some(value) = constant(expr) {
        if value.is_null() {
            return Some(Part::Null);
        }
        return Some(Part::Constant(value, type_of(expr, schema)?));
    }
    match expr.get_type(schema).ok()? {
        DataType::Null => Some(Part::Null),
        _ => type_of(expr, schema).map(Part::Of),
    }
}

/// From its field: a type may be told by a label its Arrow type alone does not have.
fn type_of(expr: &Expr, schema: &DFSchema) -> Option<Type> {
    Type::try_from(expr.to_field(schema).ok()?.1.as_ref()).ok()
}

fn type_of_field(field: &Field) -> Option<Type> {
    Type::try_from(field).ok()
}

/// A constant of type `of`, labelled as its fields are.
fn literal(value: ScalarValue, of: &Type) -> Expr {
    of.literal(value)
}

/// The value of one that is the same for every row. `DATE '2024-01-01'` is a cast.
fn constant(expr: &Expr) -> Option<ScalarValue> {
    match expr {
        Expr::Literal(value, _) => Some(value.clone()),
        Expr::Alias(alias) => constant(&alias.expr),
        Expr::Cast(cast) => constant(&cast.expr)?.cast_to(cast.field.data_type()).ok(),
        _ => None,
    }
}

/// `value` as `to`, if that is the same value. A number is none of a text's, which would be compared letter by letter.
fn same_value(value: &ScalarValue, of: &Type, to: &Type) -> Option<ScalarValue> {
    if of == to {
        return Some(value.clone());
    }
    let held = value.to_array().ok().filter(|_| to.takes_constant(of))?;
    let made = to.fit_from(of, &held).ok()?;
    // `fit_from` gives the nearest float.
    if of.rounds() && of.fit_from(to, &made).ok()? != held {
        return None;
    }
    ScalarValue::try_from_array(&made, 0).ok()
}

/// `1.5` is a float in SQL here, and as written the decimal that it is beside others.
fn as_written(value: &ScalarValue) -> Option<(ScalarValue, Type)> {
    let ScalarValue::Float64(Some(float)) = value else {
        return None;
    };
    let text = float.to_string();
    let digits = text.trim_start_matches('-');
    let (whole, part) = digits.split_once('.').unwrap_or((digits, ""));
    let scale = u8::try_from(part.len()).ok()?;
    let precision = u8::try_from(whole.len()).ok()?.checked_add(scale)?;
    let of = Type::Decimal(crate::types::Decimal::new(precision, scale)?);
    let made = same_value(&ScalarValue::from(text), &Type::Text, &of)?;
    Some((made, of))
}

/// The type all of `parts` are to be, and what each constant then is; `None` if there is nothing to tell it by.
fn common_type(parts: &mut [Part]) -> Result<Option<Type>, TypeError> {
    let mut common: Option<Type> = None;
    for part in &*parts {
        if let Part::Of(of) = part {
            common = Some(common.map_or_else(|| Ok(of.clone()), |common| common.common(of))?);
        }
    }
    if common.is_none() {
        let constants = parts.iter().filter_map(|part| match part {
            Part::Constant(_, of) => Some(of),
            _ => None,
        });
        // A text can be of any other type.
        common = constants.clone().find(|of| **of != Type::Text).or_else(|| constants.clone().next()).cloned();
    }
    let Some(mut common) = common else {
        return Ok(None);
    };
    for part in &mut *parts {
        let Part::Constant(value, of) = part else { continue };
        if same_value(value, of, &common).is_some() {
            continue;
        }
        if matches!(common, Type::Int(_) | Type::Decimal(_))
            && let Some(written) = as_written(value)
        {
            (*value, *of) = written;
        }
        common = common.common(of)?;
    }
    Ok(Some(common))
}

fn cast(expr: Expr, from: &Type, to: &Type) -> Expr {
    to.cast(from, expr)
}

/// `exprs` as one type; `None` if they are already.
fn together(exprs: &[&Expr], schema: &DFSchema) -> Result<Option<Vec<Expr>>> {
    let Some(mut parts) = exprs.iter().map(|e| part(e, schema)).collect::<Option<Vec<_>>>() else {
        return Ok(None);
    };
    let before: Vec<Option<Type>> = parts
        .iter()
        .map(|part| match part {
            Part::Null => None,
            Part::Constant(_, of) | Part::Of(of) => Some(of.clone()),
        })
        .collect();
    let Some(common) = common_type(&mut parts).map_err(external)? else {
        return Ok(None);
    };
    if before.iter().flatten().all(|of| *of == common) {
        return Ok(None);
    }
    let made = exprs.iter().zip(parts).zip(before).map(|((expr, part), before)| match part {
        _ if before.as_ref() == Some(&common) => Ok((*expr).clone()),
        Part::Null => Ok(literal(ScalarValue::try_new_null(&common.storage())?, &common)),
        Part::Constant(value, of) => {
            let made =
                same_value(&value, &of, &common).ok_or_else(|| external(TypeError::DoesNotFit(common.clone())))?;
            Ok(literal(made, &common))
        }
        Part::Of(of) => Ok(cast((*expr).clone(), &of, &common)),
    });
    made.collect::<Result<_>>().map(Some)
}

fn check_comparable<'a>(exprs: impl IntoIterator<Item = &'a Expr>, schema: &DFSchema) -> Result<()> {
    for expr in exprs {
        if let Some(of) = type_of(expr, schema) {
            of.comparable().map_err(external)?;
        }
    }
    Ok(())
}

/// `together`, of those that are then compared.
fn compared(exprs: &[&Expr], schema: &DFSchema) -> Result<Option<Vec<Expr>>> {
    let made = together(exprs, schema)?;
    match &made {
        Some(made) => check_comparable(made, schema)?,
        None => check_comparable(exprs.iter().copied(), schema)?,
    }
    Ok(made)
}

fn compares(op: Operator) -> bool {
    matches!(
        op,
        Operator::Eq
            | Operator::NotEq
            | Operator::Lt
            | Operator::LtEq
            | Operator::Gt
            | Operator::GtEq
            | Operator::IsDistinctFrom
            | Operator::IsNotDistinctFrom
    )
}

/// Those that take values of one type, beside `CASE`.
const ALIKE: &[&str] = &["coalesce", "nullif", "greatest", "least"];

/// `expr`, over the columns of `schema`, with what it compares of one type.
pub fn aligned_expr(expr: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
    expr.transform_up(|e| match e {
        Expr::BinaryExpr(BinaryExpr { left, op, right }) if compares(op) => {
            let Some(made) = compared(&[&left, &right], schema)? else {
                return Ok(Transformed::no(Expr::BinaryExpr(BinaryExpr { left, op, right })));
            };
            let [left, right] = exactly(made);
            Ok(Transformed::yes(Expr::BinaryExpr(BinaryExpr { left: Box::new(left), op, right: Box::new(right) })))
        }
        Expr::Between(between) => {
            let Some(made) = compared(&[&between.expr, &between.low, &between.high], schema)? else {
                return Ok(Transformed::no(Expr::Between(between)));
            };
            let [expr, low, high] = exactly(made).map(Box::new);
            Ok(Transformed::yes(Expr::Between(Between { expr, negated: between.negated, low, high })))
        }
        Expr::InList(of) => {
            let all: Vec<&Expr> = std::iter::once(&*of.expr).chain(&of.list).collect();
            let Some(mut made) = compared(&all, schema)? else {
                return Ok(Transformed::no(Expr::InList(of)));
            };
            let list = made.split_off(1);
            let [expr] = exactly(made).map(Box::new);
            Ok(Transformed::yes(Expr::InList(InList { expr, list, negated: of.negated })))
        }
        Expr::InSubquery(of) => in_subquery(of, schema),
        Expr::Case(case) => {
            let case = aligned_case(case, schema)?;
            let Expr::Case(made) = &case.data else { unreachable!("a CASE stays one") };
            let mut results: Vec<Expr> = made.when_then_expr.iter().map(|(_, then)| (**then).clone()).collect();
            results.extend(made.else_expr.as_deref().cloned());
            Ok(labelled(case, &results.iter().collect::<Vec<_>>(), schema))
        }
        Expr::ScalarFunction(mut call) if ALIKE.contains(&call.name()) => {
            if call.name() != "coalesce" {
                check_comparable(&call.args, schema)?;
            }
            let made = match together(&call.args.iter().collect::<Vec<_>>(), schema)? {
                Some(made) => {
                    call.args = made;
                    Transformed::yes(Expr::ScalarFunction(call))
                }
                None => Transformed::no(Expr::ScalarFunction(call)),
            };
            let Expr::ScalarFunction(call) = &made.data else { unreachable!("a call stays one") };
            let results = if call.name() == "nullif" { &call.args[..1] } else { &call.args[..] };
            let results = results.to_vec();
            Ok(labelled(made, &results.iter().collect::<Vec<_>>(), schema))
        }
        Expr::Cast(cast) => {
            // Arrow casts a value to a list as a list of it.
            if let Expr::Literal(value, _) = &*cast.expr
                && value.is_null()
                && matches!(
                    cast.field.data_type(),
                    DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(..)
                )
            {
                return Ok(Transformed::yes(Expr::Literal(ScalarValue::try_from(cast.field.data_type())?, None)));
            }
            let to = Type::try_from(cast.field.as_ref());
            match (type_of(&cast.expr, schema), to) {
                // A call its source finds, which DataFusion does not drop as a cast to what the column seems to be.
                (Some(from), Ok(to)) if crate::unsupported::is_read_at_source(&cast.expr, schema) => {
                    Ok(Transformed::yes(to.cast_exactly(&from, *cast.expr)))
                }
                (Some(from), Ok(to)) if !to.arrow_casts(&from) => {
                    crate::types::Cast::new(&from, &to).map_err(external)?;
                    Ok(Transformed::yes(to.cast(&from, *cast.expr)))
                }
                (Some(from), Ok(to)) => {
                    let made = rounded(*cast.expr, &from, &to);
                    Ok(made.update_data(|of| Expr::Cast(Cast::new_from_field(Box::new(of), cast.field))))
                }
                _ => Ok(Transformed::no(Expr::Cast(cast))),
            }
        }
        Expr::TryCast(cast) => match (type_of(&cast.expr, schema), Type::try_from(cast.field.as_ref())) {
            (Some(from), Ok(to)) => {
                let made = rounded(*cast.expr, &from, &to);
                Ok(made.update_data(|of| Expr::TryCast(TryCast::new_from_field(Box::new(of), cast.field))))
            }
            _ => Ok(Transformed::no(Expr::TryCast(cast))),
        },
        Expr::AggregateFunction(call) => {
            if call.params.distinct || matches!(call.func.name(), "min" | "max") {
                check_comparable(&call.params.args, schema)?;
            }
            check_comparable(call.params.order_by.iter().map(|sort| &sort.expr), schema)?;
            Ok(Transformed::no(Expr::AggregateFunction(call)))
        }
        Expr::WindowFunction(call) => {
            if call.params.distinct || matches!(call.fun.name(), "min" | "max") {
                check_comparable(&call.params.args, schema)?;
            }
            check_comparable(&call.params.partition_by, schema)?;
            check_comparable(call.params.order_by.iter().map(|sort| &sort.expr), schema)?;
            Ok(Transformed::no(Expr::WindowFunction(call)))
        }
        other => Ok(Transformed::no(other)),
    })
}

/// What `node` sorts or groups its rows by is of types that can be.
fn check_keys(node: &LogicalPlan, schema: &DFSchema) -> Result<()> {
    match node {
        LogicalPlan::Sort(sort) => check_comparable(sort.expr.iter().map(|sort| &sort.expr), schema),
        LogicalPlan::Aggregate(aggregate) => aggregate.group_expr.iter().try_for_each(|expr| match expr {
            Expr::GroupingSet(sets) => check_comparable(sets.distinct_expr(), schema),
            expr => check_comparable([expr], schema),
        }),
        LogicalPlan::Distinct(Distinct::All(input)) => {
            let columns: Vec<Expr> = input.schema().columns().into_iter().map(Expr::Column).collect();
            check_comparable(&columns, schema)
        }
        LogicalPlan::Distinct(Distinct::On(distinct)) => check_comparable(&distinct.on_expr, schema),
        LogicalPlan::Join(join) => check_comparable(join.on.iter().flat_map(|(left, right)| [left, right]), schema),
        LogicalPlan::Extension(node) => match Own::of(node) {
            Some(own) => check_comparable(own.keys(), schema),
            None => Ok(()),
        },
        _ => Ok(()),
    }
}

/// `made`, whose value is one of `results`, labelled as they are: DataFusion drops a label there.
fn labelled(made: Transformed<Expr>, results: &[&Expr], schema: &DFSchema) -> Transformed<Expr> {
    let of: Vec<Type> = results
        .iter()
        .filter(|e| part(e, schema).is_some_and(|p| !matches!(p, Part::Null)))
        .filter_map(|e| type_of(e, schema))
        .collect();
    let [first, rest @ ..] = &of[..] else {
        return made;
    };
    let labels = !first.field("", true).metadata().is_empty();
    if !labels || rest.iter().any(|other| other != first) || type_of(&made.data, schema).as_ref() == Some(first) {
        return made;
    }
    made.update_data(|e| first.cast(first, e))
}

fn exactly<const N: usize>(exprs: Vec<Expr>) -> [Expr; N] {
    exprs.try_into().expect("`together` gives as many as it is given")
}

fn aligned_case(mut case: Case, schema: &DFSchema) -> Result<Transformed<Expr>> {
    let mut changed = false;
    if let Some(value) = &case.expr {
        let all: Vec<&Expr> = std::iter::once(&**value).chain(case.when_then_expr.iter().map(|(w, _)| &**w)).collect();
        if let Some(made) = compared(&all, schema)? {
            let mut made = made.into_iter().map(Box::new);
            case.expr = made.next();
            case.when_then_expr.iter_mut().zip(made).for_each(|((when, _), made)| *when = made);
            changed = true;
        }
    }
    let all: Vec<&Expr> =
        case.when_then_expr.iter().map(|(_, then)| &**then).chain(case.else_expr.as_deref()).collect();
    if let Some(made) = together(&all, schema)? {
        let mut made = made.into_iter().map(Box::new);
        case.when_then_expr.iter_mut().zip(made.by_ref()).for_each(|((_, then), made)| *then = made);
        case.else_expr = made.next();
        changed = true;
    }
    Ok(Transformed::new_transformed(Expr::Case(case), changed))
}

fn in_subquery(of: InSubquery, schema: &DFSchema) -> Result<Transformed<Expr>> {
    let inner = of.subquery.subquery.schema();
    let parts = (part(&of.expr, schema), type_of_field(inner.field(0)));
    let (Some(value), Some(found)) = parts else {
        return Ok(Transformed::no(Expr::InSubquery(of)));
    };
    let mut parts = [value, Part::Of(found.clone())];
    let Some(common) = common_type(&mut parts).map_err(external)? else {
        return Ok(Transformed::no(Expr::InSubquery(of)));
    };
    common.comparable().map_err(external)?;
    let expr = match &parts[0] {
        Part::Of(own) if *own == common => of.expr,
        Part::Of(own) => Box::new(cast(*of.expr, own, &common)),
        _ => Box::new(Expr::Cast(Cast::new_from_field(of.expr, Arc::new(common.field("", true))))),
    };
    let subquery = match found == common {
        true => of.subquery.subquery,
        false => Arc::new(columns_as(&of.subquery.subquery, &[Some(common)])?),
    };
    let Subquery { outer_ref_columns, spans, .. } = of.subquery;
    let subquery = Subquery { subquery, outer_ref_columns, spans };
    Ok(Transformed::yes(Expr::InSubquery(InSubquery { expr, subquery, negated: of.negated })))
}

/// `plan` with each column of the type at its place, where there is one.
fn columns_as(plan: &Arc<LogicalPlan>, types: &[Option<Type>]) -> Result<LogicalPlan> {
    let columns = plan.schema().iter().zip(types).map(|((qualifier, field), of)| {
        let column = Expr::Column(Column::new(qualifier.cloned(), field.name()));
        match of {
            Some(of) if type_of_field(field).as_ref() != Some(of) => match type_of_field(field) {
                Some(from) => cast(column, &from, of).alias_qualified(qualifier.cloned(), field.name()),
                None => column,
            },
            _ => column,
        }
    });
    Projection::try_new(columns.collect(), Arc::clone(plan)).map(LogicalPlan::Projection)
}

fn aligned_join(mut join: Join) -> Result<Join> {
    for (left, right) in &mut join.on {
        let (Some(l), Some(r)) = (part(left, join.left.schema()), part(right, join.right.schema())) else {
            continue;
        };
        let (Part::Of(l), Part::Of(r)) = (l, r) else { continue };
        let common = l.common(&r).map_err(external)?;
        for (key, of) in [(left, l), (right, r)] {
            if of != common {
                *key = cast(key.clone(), &of, &common);
            }
        }
    }
    Ok(join)
}

fn aligned_union(union: Union) -> Result<LogicalPlan> {
    let width = union.schema.fields().len();
    let mut types: Vec<Option<Type>> = Vec::with_capacity(width);
    for at in 0..width {
        let held = union.inputs.iter().map(|input| input.schema().field(at));
        let held = held.filter(|held| *held.data_type() != DataType::Null).map(|held| type_of_field(held));
        let held = held.collect::<Option<Vec<_>>>();
        let mut common: Option<Type> = None;
        for of in held.into_iter().flatten() {
            common = Some(common.map_or_else(|| Ok(of.clone()), |common| common.common(&of)).map_err(external)?);
        }
        types.push(common);
    }
    let alike = |input: &Arc<LogicalPlan>| {
        let mut fields = input.schema().fields().iter().zip(&types);
        fields.all(|(field, of)| of.is_none() || type_of_field(field) == *of)
    };
    if union.inputs.iter().all(alike) {
        return Ok(LogicalPlan::Union(union));
    }
    let inputs = union.inputs.iter().map(|input| match alike(input) {
        true => Ok(Arc::clone(input)),
        false => columns_as(input, &types).map(Arc::new),
    });
    Union::try_new_with_loose_types(inputs.collect::<Result<_>>()?).map(LogicalPlan::Union)
}

/// `plan` with what it compares, joins and unites of one type.
pub fn aligned(plan: LogicalPlan) -> Result<LogicalPlan> {
    plan.transform_up_with_subqueries(|node| {
        let node = match node {
            LogicalPlan::Join(join) => LogicalPlan::Join(aligned_join(join)?),
            LogicalPlan::Union(union) => aligned_union(union)?,
            other => other,
        };
        let mut schema = DFSchema::empty();
        for input in node.inputs() {
            schema.merge(input.schema());
        }
        if let LogicalPlan::TableScan(scan) = &node {
            schema.merge(&scan.projected_schema);
        }
        check_keys(&node, &schema)?;
        let named = node.map_expressions(|e| {
            let name = e.schema_name().to_string();
            let aligned = aligned_expr(e, &schema)?;
            // Those above know it by its name.
            Ok(aligned.update_data(|e| if e.schema_name().to_string() == name { e } else { e.alias(name) }))
        })?;
        named.map_data(|node| node.recompute_schema())
    })
    .map(|t| t.data)
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::datatypes::Schema;
    use datafusion::prelude::SessionContext;

    use super::*;

    fn schema() -> DFSchema {
        let columns = [
            ("small", "INTEGER"),
            ("id", "BIGINT"),
            ("n", "UBIGINT"),
            ("real", "FLOAT"),
            ("price", "DOUBLE"),
            ("cost", "DECIMAL(10,2)"),
            ("name", "VARCHAR"),
            ("day", "DATE"),
            ("seen", "TIMESTAMP"),
            ("fine", "TIMESTAMP_NS"),
            ("due", "TIMESTAMPTZ"),
            ("u", "UUID"),
            ("v", "UUID"),
        ];
        let field = |(name, of): &(&str, &str)| of.parse::<Type>().unwrap().field(name, true);
        DFSchema::try_from(Schema::new(columns.iter().map(field).collect::<Vec<_>>())).unwrap()
    }

    fn written(sql: &str) -> Result<String> {
        let expr = SessionContext::new().parse_sql_expr(sql, &schema()).unwrap();
        aligned_expr(expr, &schema()).map(|aligned| aligned.data.to_string())
    }

    #[test]
    fn a_cast_null_is_a_null_of_its_type() {
        let list = DataType::List(Arc::new(Field::new_list_field(DataType::Int32, true)));
        let null = Expr::Literal(ScalarValue::Utf8(None), None);
        let cast = Expr::Cast(datafusion::logical_expr::Cast::new(Box::new(null), list.clone()));
        let made = aligned_expr(cast, &schema()).unwrap().data;
        assert_eq!(made, Expr::Literal(ScalarValue::try_from(&list).unwrap(), None));
    }

    #[test]
    fn constants_take_the_columns_type() {
        for (sql, expected) in [
            ("id = 1", "id = Int64(1)"),
            ("price > 10", "price > Float64(10)"),
            ("small = 5", "small = Int32(5)"),
            ("n = 5", "n = UInt64(5)"),
            ("cost = 2.20", "cost = Decimal128(2.20,10,2)"),
            ("day = '2024-01-01'", "day = Date32(\"2024-01-01\")"),
            ("day < TIMESTAMP '2024-01-02'", "day < Date32(\"2024-01-02\")"),
            ("seen > TIMESTAMP '2024-01-01'", "seen > TimestampMicrosecond(1704067200000000, None)"),
            ("seen > DATE '2024-01-01'", "seen > TimestampMicrosecond(1704067200000000, None)"),
            ("due > TIMESTAMP '2024-01-01'", "due > TimestampMicrosecond(1704067200000000, Some(\"UTC\"))"),
            ("id IN (1, 2)", "id IN ([Int64(1), Int64(2)])"),
            ("id BETWEEN 1 AND 2", "id BETWEEN Int64(1) AND Int64(2)"),
            ("id = NULL", "id = NULL"),
        ] {
            assert_eq!(written(sql).unwrap(), expected, "{sql}");
        }
    }

    #[test]
    fn others_take_what_they_have_in_common() {
        for (sql, expected) in [
            ("small = id", "CAST(small AS Int64) = id"),
            ("id = n", "CAST(id AS Decimal128(20, 0)) = CAST(n AS Decimal128(20, 0))"),
            ("small < price", "CAST(small AS Float64) < price"),
            ("seen = fine", "CAST(seen AS Timestamp(ns)) = fine"),
            ("small = 5000000000", "CAST(small AS Int64) = Int64(5000000000)"),
            ("n = -1", "CAST(n AS Decimal128(20, 0)) = Decimal128(-1,20,0)"),
            ("id > 1.5", "CAST(id AS Decimal128(20, 1)) > Decimal128(1.5,20,1)"),
            ("cost > 1.005", "CAST(cost AS Decimal128(11, 3)) > Decimal128(1.005,11,3)"),
            ("real = 0.1", "CAST(real AS Float64) = Float64(0.1)"),
            ("coalesce(small, id) = 1", "coalesce(CAST(small AS Int64), id) = Int64(1)"),
        ] {
            assert_eq!(written(sql).unwrap(), expected, "{sql}");
        }
    }

    /// Typed as `aligned_expr` gives it.
    fn typed(sql: &str) -> Type {
        let expr = SessionContext::new().parse_sql_expr(sql, &schema()).unwrap();
        let aligned = aligned_expr(expr, &schema()).unwrap().data;
        Type::try_from(aligned.to_field(&schema()).unwrap().1.as_ref()).unwrap()
    }

    #[test]
    fn uuids_keep_their_label() {
        let text = "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11";
        let compared = written(&format!("u = '{text}'")).unwrap();
        assert!(
            compared.starts_with("u = FixedSizeBinary(16, \"160,238,") && compared.contains("arrow.uuid"),
            "{compared}"
        );
        for sql in ["CASE WHEN id = 1 THEN u ELSE v END", "coalesce(u, v)", &format!("coalesce(u, '{text}')")] {
            assert_eq!(typed(sql), Type::Uuid, "{sql}");
        }
        assert_eq!(written("CAST(u AS VARCHAR)").unwrap(), "n6k_cast(u)");
        assert_eq!(typed("CAST(u AS VARCHAR)"), Type::Text);
        assert!(written("u = name").is_err());
        assert!(written("CAST(u AS BYTEA)").is_err());
    }

    #[test]
    fn uuids_keep_their_label_through_a_union() {
        let schema = Arc::new(Schema::new(vec![Type::Uuid.field("u", true)]));
        let context = SessionContext::new();
        let table = datafusion::datasource::empty::EmptyTable::new(schema);
        context.register_table("t", Arc::new(table)).unwrap();
        for sql in ["SELECT u FROM t UNION ALL SELECT u FROM t", "SELECT u FROM t UNION SELECT u FROM t"] {
            let plan = futures::executor::block_on(context.state().create_logical_plan(sql)).unwrap();
            let plan = aligned(plan).unwrap();
            assert_eq!(Type::try_from(plan.schema().field(0).as_ref()), Ok(Type::Uuid), "{sql}");
        }
    }

    #[test]
    fn those_with_nothing_in_common_are_refused() {
        for (sql, one, other) in [
            ("id = price", "BIGINT", "DOUBLE"),
            ("cost = price", "DECIMAL(10,2)", "DOUBLE"),
            ("name = id", "VARCHAR", "BIGINT"),
            ("name > 10", "VARCHAR", "BIGINT"),
            ("id = 'x'", "BIGINT", "VARCHAR"),
            ("seen = due", "TIMESTAMP", "TIMESTAMP WITH TIME ZONE"),
            ("CASE WHEN id = 1 THEN id ELSE price END = 1", "BIGINT", "DOUBLE"),
        ] {
            let error = written(sql).unwrap_err().to_string();
            assert!(error.contains(&format!("a {one} and a {other} cannot be compared")), "{sql}: {error}");
        }
    }

    #[test]
    fn enum_beside_text_is_its_label() {
        let levels: Type = "ENUM('low', 'high')".parse().unwrap();
        let schema = DFSchema::try_from(Schema::new(vec![levels.field("p", true), levels.field("q", true)])).unwrap();
        let written = |sql: &str| {
            let expr = SessionContext::new().parse_sql_expr(sql, &schema).unwrap();
            aligned_expr(expr, &schema).unwrap().data.to_string()
        };
        assert!(written("p > 'low'").starts_with("n6k_cast(p) > "), "{}", written("p > 'low'"));
        assert_eq!(written("p > q"), "p > q");
    }
}
