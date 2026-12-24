//! What is compared, joined or put in one column is made one type here, before a database would choose: its own choices
//! can change a value, as `BIGINT` beside `DOUBLE` does.

use std::sync::Arc;

use arrow::array::{ArrayRef, AsArray, StringArray};
use arrow::datatypes::Float64Type;
use n6k_fusion_protocol::provider::Error;

use super::{Column, Expr, Is, Node, Relation};
use crate::types::{Decimal, Float, Type, TypeError};

/// One of those that are to be of one type.
enum Part {
    Null,
    Constant(ArrayRef, Type),
    Of(Type),
}

fn part(expr: &Expr) -> Part {
    match &expr.is {
        Is::Null => Part::Null,
        Is::Constant(value) => Part::Constant(Arc::clone(value), expr.of.clone()),
        _ if expr.of == Type::Null => Part::Null,
        _ => Part::Of(expr.of.clone()),
    }
}

/// `value` as `to`, if that is the same value. A number is none of a text's, which would be compared letter by letter.
pub(super) fn same_value(value: &ArrayRef, of: &Type, to: &Type) -> Option<ArrayRef> {
    if of == to {
        return Some(Arc::clone(value));
    }
    if !to.takes_constant(of) {
        return None;
    }
    let made = to.fit_from(of, value).ok()?;
    // `fit_from` gives the nearest float.
    if of.rounds() && of.fit_from(to, &made).ok()?.as_ref() != value.as_ref() {
        return None;
    }
    Some(made)
}

/// `1.5` is a float in SQL here, and as written the decimal that it is beside others.
fn as_written(value: &ArrayRef, of: &Type) -> Option<(ArrayRef, Type)> {
    if *of != Type::Float(Float::F64) {
        return None;
    }
    let text = value.as_primitive::<Float64Type>().value(0).to_string();
    let digits = text.trim_start_matches('-');
    let (whole, part) = digits.split_once('.').unwrap_or((digits, ""));
    let scale = u8::try_from(part.len()).ok()?;
    let precision = u8::try_from(whole.len()).ok()?.checked_add(scale)?;
    let of = Type::Decimal(Decimal::new(precision, scale)?);
    let text: ArrayRef = Arc::new(StringArray::from(vec![text]));
    Some((same_value(&text, &Type::Text, &of)?, of))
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
            && let Some(written) = as_written(value, of)
        {
            (*value, *of) = written;
        }
        common = common.common(of)?;
    }
    Ok(Some(common))
}

/// `expr` as `to`, which `common_type` gave.
fn cast(expr: Expr, to: &Type) -> Expr {
    if expr.of == *to { expr } else { Expr::new(to.clone(), Is::Cast(Box::new(expr))) }
}

/// `exprs` as one type, which this gives too; `None` where all are NULL.
pub(super) fn together(exprs: Vec<Expr>) -> Result<(Vec<Expr>, Option<Type>), Error> {
    let mut parts: Vec<Part> = exprs.iter().map(part).collect();
    let Some(common) = common_type(&mut parts)? else {
        return Ok((exprs, None));
    };
    let made = exprs.into_iter().zip(parts).map(|(expr, part)| match part {
        Part::Null => Ok(Expr::new(common.clone(), Is::Null)),
        Part::Constant(value, of) => {
            let made = same_value(&value, &of, &common).ok_or_else(|| TypeError::DoesNotFit(common.clone()))?;
            Ok(Expr::new(common.clone(), Is::Constant(made)))
        }
        Part::Of(_) => Ok(cast(expr, &common)),
    });
    Ok((made.collect::<Result<_, TypeError>>()?, Some(common)))
}

/// `together`, of those that are then compared.
pub(super) fn compared(exprs: Vec<Expr>) -> Result<Vec<Expr>, Error> {
    let (made, _) = together(exprs)?;
    made.iter().try_for_each(|expr| expr.of.comparable())?;
    Ok(made)
}

/// `value`, and the relation of one column it is looked for in, as one type.
pub(super) fn compared_within(value: Expr, among: Relation) -> Result<(Expr, Relation), Error> {
    let found = among.columns[0].of.clone();
    let mut parts = [part(&value), if found == Type::Null { Part::Null } else { Part::Of(found) }];
    let Some(common) = common_type(&mut parts)? else {
        return Ok((value, among));
    };
    common.comparable()?;
    let value = match &parts[0] {
        Part::Null => Expr::new(common.clone(), Is::Null),
        Part::Constant(held, of) => {
            let made = same_value(held, of, &common).ok_or_else(|| TypeError::DoesNotFit(common.clone()))?;
            Expr::new(common.clone(), Is::Constant(made))
        }
        Part::Of(_) => cast(value, &common),
    };
    Ok((value, columns_as(among, &[common])))
}

/// `relation` with each column of the type at its place.
fn columns_as(relation: Relation, types: &[Type]) -> Relation {
    if relation.columns.iter().map(|column| &column.of).eq(types) {
        return relation;
    }
    let exprs = relation.columns.iter().zip(types).enumerate();
    let exprs = exprs.map(|(at, (column, to))| cast(Expr::new(column.of.clone(), Is::Column(at)), to));
    let columns = relation.columns.iter().zip(types).map(|(column, of)| Column { of: of.clone(), ..column.clone() });
    Relation { columns: columns.collect(), node: Node::Project { exprs: exprs.collect(), input: Box::new(relation) } }
}

/// `inputs`, of as many columns each, with each column of one type through them all.
pub(super) fn united(inputs: Vec<Relation>) -> Result<Vec<Relation>, Error> {
    let width = inputs[0].columns.len();
    let types = (0..width).map(|at| {
        let mut held = inputs.iter().map(|input| &input.columns[at].of);
        held.try_fold(Type::Null, |common, of| common.common(of))
    });
    let types = types.collect::<Result<Vec<_>, _>>()?;
    Ok(inputs.into_iter().map(|input| columns_as(input, &types)).collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn of(name: &str) -> Type {
        name.parse().unwrap()
    }

    fn column(name: &str) -> Expr {
        Expr::new(of(name), Is::Column(0))
    }

    fn constant(name: &str, text: &str) -> Expr {
        Expr::new(of(name), Is::Constant(of(name).read_constant(text).unwrap()))
    }

    /// Each as its type, and as its value where it is a constant.
    fn said(exprs: Vec<Expr>) -> Result<Vec<String>, String> {
        let said = |expr: Expr| match &expr.is {
            Is::Constant(value) => format!("{} {}", expr.of, expr.of.write_constant(value).unwrap()),
            Is::Cast(from) => format!("{} of {}", expr.of, from.of),
            Is::Null => format!("{} NULL", expr.of),
            _ => expr.of.to_string(),
        };
        Ok(compared(exprs).map_err(|e| e.message)?.into_iter().map(said).collect())
    }

    #[test]
    fn constant_takes_the_columns_type() {
        for (left, name, text, right) in [
            ("BIGINT", "INTEGER", "1", "BIGINT 1"),
            ("DOUBLE", "INTEGER", "10", "DOUBLE 10.0"),
            ("UBIGINT", "INTEGER", "5", "UBIGINT 5"),
            ("DECIMAL(10,2)", "DOUBLE", "2.2", "DECIMAL(10,2) 2.20"),
            ("DATE", "VARCHAR", "2024-01-01", "DATE 2024-01-01"),
            ("DATE", "TIMESTAMP", "2024-01-02", "DATE 2024-01-02"),
            ("TIMESTAMP", "DATE", "2024-01-01", "TIMESTAMP 2024-01-01 00:00:00"),
        ] {
            let made = said(vec![column(left), constant(name, text)]).unwrap();
            assert_eq!(made, [left, right], "{left} {name} {text}");
        }
        let null = Expr::new(of("INTEGER"), Is::Null);
        assert_eq!(said(vec![column("BIGINT"), null]).unwrap(), ["BIGINT", "BIGINT NULL"]);
    }

    #[test]
    fn others_take_what_they_have_in_common() {
        for (exprs, made) in [
            (vec![column("INTEGER"), column("BIGINT")], ["BIGINT of INTEGER", "BIGINT"]),
            (vec![column("BIGINT"), column("UBIGINT")], ["DECIMAL(20,0) of BIGINT", "DECIMAL(20,0) of UBIGINT"]),
            (vec![column("INTEGER"), constant("BIGINT", "5000000000")], ["BIGINT of INTEGER", "BIGINT 5000000000"]),
            (vec![column("BIGINT"), constant("DOUBLE", "1.5")], ["DECIMAL(20,1) of BIGINT", "DECIMAL(20,1) 1.5"]),
            (vec![column("FLOAT"), constant("DOUBLE", "0.1")], ["DOUBLE of FLOAT", "DOUBLE 0.1"]),
            (vec![column("ENUM('a', 'b')"), constant("VARCHAR", "c")], ["VARCHAR of ENUM('a', 'b')", "VARCHAR c"]),
        ] {
            assert_eq!(said(exprs).unwrap(), made);
        }
    }

    #[test]
    fn those_with_nothing_in_common_are_refused() {
        for (left, right) in [
            (column("BIGINT"), column("DOUBLE")),
            (column("VARCHAR"), constant("INTEGER", "10")),
            (column("BIGINT"), constant("VARCHAR", "x")),
            (column("TIMESTAMP"), column("TIMESTAMPTZ")),
        ] {
            let error = said(vec![left, right]).unwrap_err();
            assert!(error.contains("cannot be compared"), "{error}");
        }
    }
}
