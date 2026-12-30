use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, ListArray, UInt64Array, new_empty_array, new_null_array};
use arrow::buffer::OffsetBuffer;
use arrow::compute::{concat, take};
use arrow::datatypes::{DataType, Field};

use super::cast::{castable, converted};
use super::definition::{Definition, strict};
use super::{DEEPEST, Type, TypeError};

/// The type of a list of `item`, and the one of `items`, each an array of one, or `None` for a NULL.
pub(crate) fn list_of(item: &Type, items: Vec<Option<ArrayRef>>) -> Option<(Type, ArrayRef)> {
    let storage = item.storage();
    let items: Vec<ArrayRef> = items.into_iter().map(|of| of.unwrap_or_else(|| new_null_array(&storage, 1))).collect();
    let held: Vec<&dyn Array> = items.iter().map(AsRef::as_ref).collect();
    let held = if held.is_empty() { new_empty_array(&storage) } else { concat(&held).ok()? };
    let offsets = OffsetBuffer::from_lengths([held.len()]);
    let list = ListArray::try_new(Arc::new(item.field("item", true)), offsets, held, None).ok()?;
    Some((Type::List(Box::new(item.clone())), Arc::new(list)))
}

/// The items of a list as DuckDB writes it, each as it is written; `None` if it is none.
fn split(text: &str) -> Option<Vec<&str>> {
    let within = text.trim().strip_prefix('[')?.strip_suffix(']')?;
    let (mut items, mut from) = (Vec::new(), 0);
    let (mut open, mut quote, mut is_escaped) = (Vec::new(), None, false);
    for (at, c) in within.char_indices() {
        match (quote, c) {
            (Some(_), _) if std::mem::take(&mut is_escaped) => {}
            (Some(_), '\\') => is_escaped = true,
            (Some(ends), _) => quote = quote.filter(|_| c != ends),
            (None, '\'' | '"') => quote = Some(c),
            (None, '[') => open.push(']'),
            (None, '{') => open.push('}'),
            (None, '(') => open.push(')'),
            (None, ']' | '}' | ')') if open.pop() != Some(c) => return None,
            (None, ',') if open.is_empty() => {
                items.push(within[from..at].trim());
                from = at + 1;
            }
            _ => {}
        }
    }
    if quote.is_some() || !open.is_empty() {
        return None;
    }
    let last = within[from..].trim();
    if !items.is_empty() || !last.is_empty() {
        items.push(last);
    }
    Some(items)
}

/// `item` without its quotes. Only within them does a backslash escape.
fn unquoted(item: &str) -> String {
    let (mut text, mut quote, mut chars) = (String::with_capacity(item.len()), None, item.chars());
    while let Some(c) = chars.next() {
        match (quote, c) {
            (Some(_), '\\') => text.extend(chars.next()),
            (Some(ends), _) if c == ends => quote = None,
            (None, '\'' | '"') => quote = Some(c),
            _ => text.push(c),
        }
    }
    text
}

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

    fn write_constant(&self, value: &ArrayRef) -> Option<String> {
        let items = value.as_list_opt::<i32>()?.value(0);
        let is_list = matches!(self.as_ref(), Type::List(_));
        let write = |at: usize| match items.is_null(at) {
            true => Some("NULL".to_owned()),
            false => {
                let text = self.as_ref().write_constant(&items.slice(at, 1))?;
                Some(if is_list { text } else { format!("'{}'", text.replace('\\', "\\\\").replace('\'', "\\'")) })
            }
        };
        Some(format!("[{}]", (0..items.len()).map(write).collect::<Option<Vec<_>>>()?.join(", ")))
    }

    fn read_constant(&self, text: &ArrayRef) -> Option<ArrayRef> {
        let item = self.as_ref();
        let read = |text: &str| match item {
            _ if text.eq_ignore_ascii_case("NULL") => Some(None),
            Type::List(_) => item.read_constant(text).ok().map(Some),
            _ => item.read_constant(&unquoted(text)).ok().map(Some),
        };
        let items = split(text.as_string::<i32>().value(0))?.into_iter().map(read).collect::<Option<_>>()?;
        list_of(item, items).map(|(_, list)| list)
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
