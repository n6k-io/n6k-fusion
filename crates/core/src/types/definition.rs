use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef};
use datafusion::arrow::compute::{CastOptions, can_cast_types, cast_with_options};
use datafusion::arrow::datatypes::DataType;
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::logical_expr::Expr;

use super::{Type, TypeError};

/// All there is to say of one type. `Type::definition` and `KNOWN` are the only lists of those there are.
///
/// One labelled by an extension type is held as another type's values (`extension`): what is not said of it is not
/// done, as Arrow would do it to those values instead.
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

    /// Whether Arrow tells its values apart, and which comes first, as databases do.
    fn is_comparable(&self) -> bool {
        self.extension().is_none()
    }

    /// Whether what `fitted` makes of it may be only the nearest there is.
    fn rounds(&self) -> bool {
        false
    }

    /// A value as the text a client says it by; `None` if there is none that every database reads.
    fn write_constant(&self, _value: &ArrayRef) -> Option<String> {
        None
    }

    /// The value a client says by `text`, an array of one.
    fn read_constant(&self, text: &ArrayRef) -> Option<ArrayRef> {
        self.fitted(&Type::Text, text)
    }

    /// The Arrow extension type its fields are labelled with, where its Arrow type alone does not tell it.
    fn extension(&self) -> Option<&'static str> {
        None
    }

    /// Its values as text.
    fn as_text(&self, values: &ArrayRef) -> Option<ArrayRef> {
        if self.extension().is_some() { None } else { strict(values, &DataType::Utf8) }
    }

    /// A cast of `expr`, of type `from`, to it, where Arrow's would not do: `None` where it would.
    fn cast_from(&self, _from: &Type, _expr: Expr) -> Option<Expr> {
        None
    }

    /// A cast of `expr`, of it, to text, where Arrow's would not do.
    fn cast_to_text(&self, _expr: Expr) -> Option<Expr> {
        None
    }

    /// Whether there is a cast to it from another type.
    fn takes(&self, from: &Type) -> bool {
        let labelled = self.extension().is_some() || from.is_labelled();
        !labelled && can_cast_types(&from.storage(), &self.arrow())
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

/// As Arrow writes it.
pub(super) fn shown(value: &ArrayRef) -> Option<String> {
    array_value_to_string(value, 0).ok()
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
