use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, ListArray, UInt64Array};
use datafusion::arrow::compute::take;
use datafusion::arrow::datatypes::{DataType, Field};

use super::cast::{castable, converted};
use super::definition::{Definition, strict};
use super::{DEEPEST, Type, TypeError};

/// Its items'.
impl Definition for Box<Type> {
    fn from_arrow(held: &DataType) -> Option<Result<Type, TypeError>> {
        match held {
            DataType::List(item)
            | DataType::LargeList(item)
            | DataType::FixedSizeList(item, _)
            | DataType::ListView(item)
            | DataType::LargeListView(item) => {
                Some(Type::try_from(item.as_ref()).map(|item| Type::List(Self::new(item))))
            }
            _ => None,
        }
    }

    fn from_name(name: &str) -> Option<Type> {
        let (mut item, mut depth) = (name, 0);
        while let Some(inner) = item.strip_suffix("[]") {
            (item, depth) = (inner.trim_end(), depth + 1);
        }
        if !(1..=DEEPEST).contains(&depth) {
            return None;
        }
        let item = item.parse().ok()?;
        Some((0..depth).fold(item, |item, _| Type::List(Self::new(item))))
    }

    fn arrow(&self) -> DataType {
        DataType::List(Arc::new(self.field("item", true)))
    }

    fn name(&self) -> String {
        format!("{}[]", self.as_ref())
    }

    fn depth(&self) -> usize {
        1 + self.definition().depth()
    }

    /// Arrow would make a list of any one value.
    fn takes(&self, from: &Type) -> bool {
        matches!(from, Type::List(from) if castable(from, self))
    }

    fn takes_constant(&self, of: &Type) -> bool {
        matches!(of, Type::List(_))
    }

    fn fitted(&self, from: &Type, values: &ArrayRef) -> Option<ArrayRef> {
        let Type::List(from) = from else {
            return None;
        };
        let lists = match values.data_type() {
            DataType::List(_) => Arc::clone(values),
            DataType::LargeList(item)
            | DataType::FixedSizeList(item, _)
            | DataType::ListView(item)
            | DataType::LargeListView(item) => strict(values, &DataType::List(Arc::clone(item)))?,
            _ => return None,
        };
        // Leaves out what is under a NULL or outside a slice: it is of no row, and need not fit.
        let lists = take(&lists, &UInt64Array::from_iter_values(0..lists.len() as u64), None).ok()?;
        let lists = lists.as_list::<i32>();
        let items = converted(from, self, lists.values())?;
        let item = Arc::new(self.as_ref().field("item", true));
        Some(Arc::new(ListArray::try_new(item, lists.offsets().clone(), items, lists.nulls().cloned()).ok()?))
    }

    fn common(&self, other: &Type) -> Option<Type> {
        match other {
            Type::List(other) => Some(Type::List(Self::new(self.as_ref().common(other).ok()?))),
            _ => None,
        }
    }

    fn widens_to(&self, wider: &Type) -> bool {
        matches!(wider, Type::List(wider) if self.as_ref().widens_to(wider))
    }

    /// Its items may.
    fn rounds(&self) -> bool {
        true
    }

    fn is_comparable(&self) -> bool {
        self.definition().is_comparable()
    }

    fn duckdb_field(&self, name: &str, nullable: bool) -> Option<Field> {
        let item = self.as_ref();
        item.has_duckdb_layout()
            .then(|| Field::new(name, DataType::List(Arc::new(item.duckdb_field("item", true))), nullable))
    }

    fn to_duckdb(&self, values: &ArrayRef) -> Option<Result<ArrayRef, TypeError>> {
        let item = self.as_ref();
        if !item.has_duckdb_layout() {
            return None;
        }
        let made = (|| {
            let lists = take(values, &UInt64Array::from_iter_values(0..values.len() as u64), None).ok()?;
            let lists = lists.as_list_opt::<i32>()?;
            let items = item.to_duckdb(lists.values()).ok()?;
            let field = Arc::new(item.duckdb_field("item", true));
            Some(Arc::new(ListArray::try_new(field, lists.offsets().clone(), items, lists.nulls().cloned()).ok()?)
                as ArrayRef)
        })();
        Some(made.ok_or_else(|| TypeError::DoesNotFit(Type::List(self.clone()))))
    }
}
