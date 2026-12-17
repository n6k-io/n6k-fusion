use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef};
use datafusion::arrow::compute::{CastOptions, can_cast_types, cast_with_options};
use datafusion::arrow::datatypes::DataType;

use super::{Type, TypeError};

/// All there is to say of one type. `Type::definition` and `KNOWN` are the only lists of those there are.
pub(super) trait Definition {
    /// That of `held`; `None` if it is not one of these.
    fn from_arrow(held: &DataType) -> Option<Result<Type, TypeError>>
    where
        Self: Sized;

    /// That of an Arrow extension type, by its name and what holds it.
    fn from_extension(_name: &str, _held: &DataType) -> Option<Type>
    where
        Self: Sized,
    {
        None
    }

    /// Whatever the case of its letters. It may have more names than `name` gives.
    fn from_name(name: &str) -> Option<Type>
    where
        Self: Sized;

    /// The one Arrow form it is served in.
    fn arrow(&self) -> DataType;

    fn name(&self) -> String;

    /// How many types it is within.
    fn depth(&self) -> usize {
        0
    }

    /// Whether there is a cast to it from another type.
    fn takes(&self, from: &Type) -> bool {
        can_cast_types(&from.into(), &self.arrow())
    }

    /// Whether a constant of another type may be taken for one of it, where the two are compared.
    fn takes_constant(&self, of: &Type) -> bool {
        *of == Type::Text
    }

    /// Values of it in a layout Arrow casts as what they are.
    fn plain(&self, values: &ArrayRef) -> Option<ArrayRef> {
        Some(Arc::clone(values))
    }

    /// Plain `values` of another type as it; `None` if one does not fit.
    fn fitted(&self, from: &Type, values: &ArrayRef) -> Option<ArrayRef> {
        match from {
            Type::Text => strict(values, &self.arrow()),
            _ => exact(values, &self.arrow(), values.data_type()),
        }
    }

    /// The smallest type that holds every value of it and of another.
    fn common(&self, _other: &Type) -> Option<Type> {
        None
    }

    /// Whether another type holds every value of it.
    fn widens_to(&self, wider: &Type) -> bool {
        self.common(wider).as_ref() == Some(wider)
    }
}

/// An error in place of a NULL.
pub(super) fn strict(values: &dyn Array, to: &DataType) -> Option<ArrayRef> {
    cast_with_options(values, to, &CastOptions { safe: false, ..CastOptions::default() }).ok()
}

/// `None` unless what is made is the same as what it is made of, both seen as `seen_as`.
pub(super) fn exact(values: &ArrayRef, to: &DataType, seen_as: &DataType) -> Option<ArrayRef> {
    let made = strict(values, to)?;
    (*strict(values, seen_as)? == *strict(&made, seen_as)?).then_some(made)
}
