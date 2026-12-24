//! The label of a column whose type is not supported: only whether each of its values is NULL is held.

use std::collections::HashMap;

use arrow::datatypes::Field;

use super::{ColumnError, TypeError};

/// The Arrow extension type of a column its source alone reads. A cast drops it, as of any extension type.
pub const LABEL: &str = "n6k.unsupported";

/// The label of the column `column`, as `reason` reads it.
pub(crate) fn label(column: &str, reason: &TypeError) -> HashMap<String, String> {
    let (named, at_source) = match reason {
        TypeError::AtSource(named) => (named.clone(), true),
        TypeError::Unsupported(named) => (named.clone(), false),
        other => (other.to_string(), false),
    };
    let said = format!("{}\t{named}\t{column}", if at_source { "source" } else { "none" });
    HashMap::from([
        ("ARROW:extension:name".to_owned(), LABEL.to_owned()),
        ("ARROW:extension:metadata".to_owned(), said),
    ])
}

/// Why `field` may not be read as it is, naming the table's column it is of.
pub fn reason(field: &Field) -> Option<ColumnError> {
    if field.extension_type_name() != Some(LABEL) {
        return None;
    }
    // The column's name may hold anything, so it comes last.
    let mut said = field.extension_type_metadata()?.splitn(3, '\t');
    let (at_source, named, column) = (said.next()?, said.next()?.to_owned(), said.next()?.to_owned());
    let error = if at_source == "source" { TypeError::AtSource(named) } else { TypeError::Unsupported(named) };
    Some(ColumnError { column, error })
}
