use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, MapArray, StructArray, UInt64Array};
use datafusion::arrow::compute::take;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Fields};

use super::cast::{castable, converted};
use super::definition::Definition;
use super::structure::split;
use super::{Type, TypeError};

/// Of keys, none NULL, each to a value.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Map {
    pub key: Box<Type>,
    pub value: Box<Type>,
}

impl Map {
    pub fn new(key: Type, value: Type) -> Self {
        Self { key: Box::new(key), value: Box::new(value) }
    }

    fn entries(key: Field, value: Field) -> FieldRef {
        Arc::new(Field::new("entries", DataType::Struct(Fields::from(vec![key, value])), false))
    }

    fn held(key: Field, value: Field) -> DataType {
        DataType::Map(Self::entries(key, value), false)
    }

    /// `maps`, of no entry outside their rows, with keys and values made by `key` and `value`.
    fn remade(
        maps: &MapArray,
        key: Field,
        value: Field,
        keys: impl FnOnce(&ArrayRef) -> Option<ArrayRef>,
        values: impl FnOnce(&ArrayRef) -> Option<ArrayRef>,
    ) -> Option<ArrayRef> {
        let (keys, values) = (keys(maps.keys())?, values(maps.values())?);
        let entries = Self::entries(
            key.with_data_type(keys.data_type().clone()),
            value.with_data_type(values.data_type().clone()),
        );
        let DataType::Struct(parts) = entries.data_type() else { unreachable!("entries are a struct") };
        let entries_array = StructArray::try_new(parts.clone(), vec![keys, values], None).ok()?;
        Some(Arc::new(
            MapArray::try_new(entries, maps.offsets().clone(), entries_array, maps.nulls().cloned(), false).ok()?,
        ))
    }
}

/// Leaves out what is under a NULL or outside a slice: it is of no row.
fn compact(values: &ArrayRef) -> Option<ArrayRef> {
    take(values, &UInt64Array::from_iter_values(0..values.len() as u64), None).ok()
}

impl Definition for Map {
    fn from_arrow(held: &DataType) -> Option<Result<Type, TypeError>> {
        let DataType::Map(entries, _) = held else {
            return None;
        };
        let DataType::Struct(parts) = entries.data_type() else {
            return Some(Err(TypeError::Unsupported(held.to_string())));
        };
        let [key, value] = &parts[..] else {
            return Some(Err(TypeError::Unsupported(held.to_string())));
        };
        Some(
            Type::try_from(key.as_ref()).and_then(|key| Ok(Type::Map(Self::new(key, Type::try_from(value.as_ref())?)))),
        )
    }

    /// As DuckDB writes it: `MAP(VARCHAR, INTEGER)`.
    fn from_name(name: &str) -> Option<Type> {
        let (kind, rest) = name.strip_suffix(')')?.split_once('(')?;
        if !kind.trim_end().eq_ignore_ascii_case("MAP") {
            return None;
        }
        let [key, value] = split(rest)?[..] else {
            return None;
        };
        Some(Type::Map(Self::new(key.parse().ok()?, value.parse().ok()?)))
    }

    fn arrow(&self) -> DataType {
        Self::held(Type::field(&self.key, "key", false), Type::field(&self.value, "value", true))
    }

    fn name(&self) -> String {
        format!("MAP({}, {})", self.key, self.value)
    }

    fn depth(&self) -> usize {
        1 + Type::definition(&self.key).depth().max(Type::definition(&self.value).depth())
    }

    /// Arrow compares no maps.
    fn is_comparable(&self) -> bool {
        false
    }

    fn takes(&self, from: &Type) -> bool {
        matches!(from, Type::Map(from) if castable(&from.key, &self.key) && castable(&from.value, &self.value))
    }

    fn takes_constant(&self, of: &Type) -> bool {
        matches!(of, Type::Map(_))
    }

    fn fitted(&self, from: &Type, values: &ArrayRef) -> Option<ArrayRef> {
        let Type::Map(from) = from else {
            return None;
        };
        let maps = compact(values)?;
        let maps = maps.as_map_opt()?;
        let (key, value) = (Type::field(&self.key, "key", false), Type::field(&self.value, "value", true));
        Map::remade(
            maps,
            key,
            value,
            |keys| converted(&from.key, &self.key, keys),
            |values| converted(&from.value, &self.value, values),
        )
    }

    fn common(&self, other: &Type) -> Option<Type> {
        let Type::Map(other) = other else {
            return None;
        };
        Some(Type::Map(Self::new(
            Type::common(&self.key, &other.key).ok()?,
            Type::common(&self.value, &other.value).ok()?,
        )))
    }

    fn widens_to(&self, wider: &Type) -> bool {
        matches!(wider, Type::Map(wider) if Type::widens_to(&self.key, &wider.key) && Type::widens_to(&self.value, &wider.value))
    }

    /// Its keys or values may.
    fn rounds(&self) -> bool {
        true
    }

    fn duckdb_field(&self, name: &str, nullable: bool) -> Option<Field> {
        (Type::has_duckdb_layout(&self.key) || Type::has_duckdb_layout(&self.value)).then(|| {
            let held =
                Self::held(Type::duckdb_field(&self.key, "key", false), Type::duckdb_field(&self.value, "value", true));
            Field::new(name, held, nullable)
        })
    }

    fn to_duckdb(&self, values: &ArrayRef) -> Option<Result<ArrayRef, TypeError>> {
        if !Type::has_duckdb_layout(&self.key) && !Type::has_duckdb_layout(&self.value) {
            return None;
        }
        let made = compact(values).and_then(|maps| {
            Map::remade(
                maps.as_map_opt()?,
                Type::duckdb_field(&self.key, "key", false),
                Type::duckdb_field(&self.value, "value", true),
                |keys| Type::to_duckdb(&self.key, keys).ok(),
                |values| Type::to_duckdb(&self.value, values).ok(),
            )
        });
        Some(made.ok_or_else(|| TypeError::DoesNotFit(Type::Map(self.clone()))))
    }
}
