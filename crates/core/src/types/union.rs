use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, BooleanArray, UInt32Array, UnionArray};
use datafusion::arrow::compute::{nullif, take};
use datafusion::arrow::datatypes::{DataType, Field, UnionFields, UnionMode};

use super::cast::{castable, converted};
use super::definition::Definition;
use super::structure::{field, of, split};
use super::{Fields, Type, TypeError};

/// One of its members in each row, each of a name and type of its own.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Members(pub Fields);

impl Members {
    /// `None` if there are none, two of one name, or more than Arrow numbers.
    pub fn new(members: Fields) -> Option<Self> {
        let Some(Type::Struct(members)) = of(members) else { return None };
        (members.len() <= i8::MAX as usize).then_some(Self(members))
    }

    fn held(&self, field: impl Fn(&Type, &str) -> Field) -> DataType {
        let fields = self.0.iter().map(|(name, of)| field(of, name));
        DataType::Union(UnionFields::from_fields(fields), UnionMode::Sparse)
    }

    /// `members`, sparse, with each member's values made by `made`.
    fn remade(
        &self,
        values: &ArrayRef,
        field: impl Fn(&Type, &str) -> Field,
        made: impl Fn(usize, &Type, &ArrayRef) -> Option<ArrayRef>,
    ) -> Option<ArrayRef> {
        let unions = values.as_union_opt()?;
        let DataType::Union(fields, UnionMode::Sparse) = self.held(field) else { unreachable!("a sparse union") };
        let children =
            self.0.iter().zip(fields.iter()).enumerate().map(|(at, ((_, of), (id, _)))| made(at, of, unions.child(id)));
        let children = children.collect::<Option<Vec<_>>>()?;
        Some(Arc::new(UnionArray::try_new(fields, unions.type_ids().clone(), None, children).ok()?))
    }
}

impl Definition for Members {
    fn from_arrow(held: &DataType) -> Option<Result<Type, TypeError>> {
        let DataType::Union(fields, _) = held else {
            return None;
        };
        let members = fields.iter().map(|(_, field)| Ok((field.name().clone(), Type::try_from(field.as_ref())?)));
        let members = members.collect::<Result<Fields, _>>();
        Some(members.and_then(|members| {
            Self::new(members).map(Type::Union).ok_or_else(|| TypeError::Unsupported(held.to_string()))
        }))
    }

    /// As DuckDB writes it: `UNION(a INTEGER, b VARCHAR)`.
    fn from_name(name: &str) -> Option<Type> {
        let (kind, members) = name.strip_suffix(')')?.split_once('(')?;
        if !kind.trim_end().eq_ignore_ascii_case("UNION") {
            return None;
        }
        Self::new(split(members)?.into_iter().map(field).collect::<Option<_>>()?).map(Type::Union)
    }

    fn arrow(&self) -> DataType {
        self.held(|of, name| of.field(name, true))
    }

    fn name(&self) -> String {
        let member = |(name, of): &(String, Type)| format!("\"{}\" {of}", name.replace('"', "\"\""));
        format!("UNION({})", self.0.iter().map(member).collect::<Vec<_>>().join(", "))
    }

    fn depth(&self) -> usize {
        1 + self.0.iter().map(|(_, of)| of.definition().depth()).max().unwrap_or(0)
    }

    /// Of no one order across members.
    fn is_comparable(&self) -> bool {
        false
    }

    fn takes(&self, from: &Type) -> bool {
        paired(from, self).is_some_and(|pairs| pairs.iter().all(|(from, to)| castable(from, to)))
    }

    fn takes_constant(&self, _of: &Type) -> bool {
        false
    }

    /// Dense, each member's values at its own offsets, made sparse: of one value a row each.
    fn plain(&self, values: &ArrayRef) -> Option<ArrayRef> {
        let DataType::Union(fields, UnionMode::Dense) = values.data_type() else {
            return Some(Arc::clone(values));
        };
        let unions = values.as_union();
        let offsets = unions.offsets()?;
        let children = fields.iter().map(|(id, _)| {
            let at = unions.type_ids().iter().zip(offsets.iter());
            let at: UInt32Array = at.map(|(of, at)| (*of == id).then_some(*at as u32)).collect();
            take(unions.child(id), &at, None).ok()
        });
        let children = children.collect::<Option<Vec<_>>>()?;
        Some(Arc::new(UnionArray::try_new(fields.clone(), unions.type_ids().clone(), None, children).ok()?))
    }

    fn fitted(&self, from: &Type, values: &ArrayRef) -> Option<ArrayRef> {
        let pairs = paired(from, self)?;
        let ids = values.as_union_opt()?.type_ids().clone();
        let made = |at: usize, of: &Type, values: &ArrayRef| {
            // What another member holds in a row is of no row, and need not fit.
            let other = BooleanArray::from_iter(ids.iter().map(|id| Some(*id as usize != at)));
            converted(pairs[at].0, of, &nullif(values, &other).ok()?)
        };
        self.remade(values, |of, name| of.field(name, true), made)
    }

    fn duckdb_field(&self, name: &str, nullable: bool) -> Option<Field> {
        self.0
            .iter()
            .any(|(_, of)| of.has_duckdb_layout())
            .then(|| Field::new(name, self.held(|of, name| of.duckdb_field(name, true)), nullable))
    }

    fn to_duckdb(&self, values: &ArrayRef) -> Option<Result<ArrayRef, TypeError>> {
        if !self.0.iter().any(|(_, of)| of.has_duckdb_layout()) {
            return None;
        }
        let made =
            self.remade(values, |of, name| of.duckdb_field(name, true), |_, of, values| of.to_duckdb(values).ok());
        Some(made.ok_or_else(|| TypeError::DoesNotFit(Type::Union(self.clone()))))
    }
}

/// Each member's type in both; `None` unless `one` is a union of the same names in the same order.
fn paired<'a>(one: &'a Type, other: &'a Members) -> Option<Vec<(&'a Type, &'a Type)>> {
    let Type::Union(one) = one else {
        return None;
    };
    let alike = one.0.len() == other.0.len() && one.0.iter().zip(&other.0).all(|((one, _), (other, _))| one == other);
    alike.then(|| one.0.iter().zip(&other.0).map(|((_, one), (_, other))| (one, other)).collect())
}
