use std::collections::HashSet;
use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, BooleanArray, StructArray};
use datafusion::arrow::compute::nullif;
use datafusion::arrow::datatypes::{DataType, Field};

use super::cast::{castable, converted};
use super::definition::Definition;
use super::{DEEPEST, Fields, Type, TypeError};

impl Definition for Fields {
    fn from_arrow(held: &DataType) -> Option<Result<Type, TypeError>> {
        let DataType::Struct(fields) = held else {
            return None;
        };
        let fields = fields.iter().map(|field| Ok((field.name().clone(), Type::try_from(field.as_ref())?)));
        let fields = fields.collect::<Result<_, _>>();
        Some(fields.and_then(|fields| of(fields).ok_or_else(|| TypeError::Unsupported(held.to_string()))))
    }

    fn from_name(name: &str) -> Option<Type> {
        let (kind, fields) = name.strip_suffix(')')?.split_once('(')?;
        if !kind.trim_end().eq_ignore_ascii_case("STRUCT") {
            return None;
        }
        of(split(fields)?.into_iter().map(field).collect::<Option<_>>()?)
    }

    fn arrow(&self) -> DataType {
        DataType::Struct(self.iter().map(|(name, of)| of.field(name, true)).collect())
    }

    fn name(&self) -> String {
        let field = |(name, of): &(String, Type)| format!("\"{}\" {of}", name.replace('"', "\"\""));
        format!("STRUCT({})", self.iter().map(field).collect::<Vec<_>>().join(", "))
    }

    fn depth(&self) -> usize {
        1 + self.iter().map(|(_, of)| of.definition().depth()).max().unwrap_or(0)
    }

    fn takes(&self, from: &Type) -> bool {
        paired(from, self).is_some_and(|pairs| pairs.iter().all(|(from, to)| castable(from, to)))
    }

    fn takes_constant(&self, of: &Type) -> bool {
        matches!(of, Type::Struct(_))
    }

    fn fitted(&self, from: &Type, values: &ArrayRef) -> Option<ArrayRef> {
        let rows = values.as_struct_opt()?;
        let columns = paired(from, self)?.into_iter().zip(rows.columns()).map(|((from, to), column)| {
            // What is under a NULL is of no row, and need not fit.
            match rows.nulls() {
                Some(there) => converted(from, to, &nullif(column, &BooleanArray::new(!there.inner(), None)).ok()?),
                None => converted(from, to, column),
            }
        });
        let columns = columns.collect::<Option<Vec<_>>>()?;
        let DataType::Struct(fields) = self.arrow() else { unreachable!("that of a struct") };
        Some(Arc::new(StructArray::try_new(fields, columns, rows.nulls().cloned()).ok()?))
    }

    fn common(&self, other: &Type) -> Option<Type> {
        let common = paired(other, self)?.into_iter().map(|(other, own)| own.common(other).ok());
        let fields = self.iter().zip(common).map(|((name, _), of)| Some((name.clone(), of?)));
        Some(Type::Struct(fields.collect::<Option<_>>()?))
    }

    fn widens_to(&self, wider: &Type) -> bool {
        paired(wider, self).is_some_and(|pairs| pairs.iter().all(|(wider, own)| own.widens_to(wider)))
    }

    /// Its fields may.
    fn rounds(&self) -> bool {
        true
    }

    fn is_comparable(&self) -> bool {
        self.iter().all(|(_, of)| of.definition().is_comparable())
    }

    fn duckdb_field(&self, name: &str, nullable: bool) -> Option<Field> {
        self.iter().any(|(_, of)| of.has_duckdb_layout()).then(|| {
            let fields = self.iter().map(|(name, of)| of.duckdb_field(name, true));
            Field::new(name, DataType::Struct(fields.collect()), nullable)
        })
    }

    fn to_duckdb(&self, values: &ArrayRef) -> Option<Result<ArrayRef, TypeError>> {
        if !self.iter().any(|(_, of)| of.has_duckdb_layout()) {
            return None;
        }
        let made = (|| {
            let rows = values.as_struct_opt()?;
            let columns = self.iter().zip(rows.columns()).map(|((_, of), column)| of.to_duckdb(column).ok());
            let fields = self.iter().map(|(name, of)| of.duckdb_field(name, true)).collect();
            let columns = columns.collect::<Option<Vec<_>>>()?;
            Some(Arc::new(StructArray::try_new(fields, columns, rows.nulls().cloned()).ok()?) as ArrayRef)
        })();
        Some(made.ok_or_else(|| TypeError::DoesNotFit(Type::Struct(self.clone()))))
    }
}

/// `None` if it has no fields, or two of one name.
pub(super) fn of(fields: Fields) -> Option<Type> {
    let names: HashSet<&String> = fields.iter().map(|(name, _)| name).collect();
    (!fields.is_empty() && names.len() == fields.len()).then_some(Type::Struct(fields))
}

/// Each field's type in both; `None` unless `one` is a struct of the same names in the same order.
fn paired<'a>(one: &'a Type, other: &'a Fields) -> Option<Vec<(&'a Type, &'a Type)>> {
    let Type::Struct(one) = one else {
        return None;
    };
    let alike = one.len() == other.len() && one.iter().zip(other).all(|((one, _), (other, _))| one == other);
    alike.then(|| one.iter().zip(other).map(|((_, one), (_, other))| (one, other)).collect())
}

/// At the commas that are in no quotes or parentheses.
pub(super) fn split(fields: &str) -> Option<Vec<&str>> {
    let (mut found, mut start, mut depth, mut quoted) = (Vec::new(), 0, 0_usize, false);
    for (at, c) in fields.char_indices() {
        match c {
            '"' => quoted = !quoted,
            _ if quoted => {}
            '(' if depth == DEEPEST => return None,
            '(' => depth += 1,
            ')' => depth = depth.checked_sub(1)?,
            ',' if depth == 0 => {
                found.push(&fields[start..at]);
                start = at + 1;
            }
            _ => {}
        }
    }
    found.push(&fields[start..]);
    (depth == 0 && !quoted).then_some(found)
}

pub(super) fn field(text: &str) -> Option<(String, Type)> {
    let (name, of) = field_name(text.trim_start())?;
    Some((name, of.parse().ok()?))
}

/// As SQL has it, in double quotes or a word, and what comes after it.
fn field_name(text: &str) -> Option<(String, &str)> {
    let Some(mut rest) = text.strip_prefix('"') else {
        let (name, rest) = text.split_once(char::is_whitespace)?;
        let is_word = !name.is_empty() && name.chars().all(|c| c.is_alphanumeric() || c == '_');
        return is_word.then(|| (name.to_owned(), rest));
    };
    let mut name = String::new();
    loop {
        let (part, after) = rest.split_once('"')?;
        name.push_str(part);
        let Some(more) = after.strip_prefix('"') else {
            return Some((name, after));
        };
        name.push('"');
        rest = more;
    }
}
