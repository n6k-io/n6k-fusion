use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, MapArray, StructArray};
use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer};
use datafusion::arrow::datatypes::{DataType, Field};
use n6k_fusion_core::types::{Map, Type};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::PyDict;

use super::structure::DICT;
use super::{InPython, in_python};
use crate::column::{self, Cell, cell};
use crate::rows::{self, Values};

/// A dict.
impl InPython for Map {
    fn of_cells(&self, cells: &[Cell<'_>]) -> PyResult<ArrayRef> {
        let to = Type::Map(self.clone());
        let dicts = column::each(cells, &to, &[&DICT], |_, dict| Ok(dict.cast::<PyDict>()?.clone()))?;
        let (mut keys, mut values, mut lengths) = (Vec::new(), Vec::new(), Vec::new());
        for dict in &dicts {
            let before = keys.len();
            if let Some(dict) = dict {
                for (key, value) in dict.iter() {
                    keys.push(cell(key)?);
                    values.push(cell(value)?);
                }
            }
            lengths.push(keys.len() - before);
        }
        let keys = column::of_cells(&keys, &self.key)?;
        let values = column::of_cells(&values, &self.value)?;
        let parts = vec![
            Field::new("key", keys.data_type().clone(), false),
            Field::new("value", values.data_type().clone(), true),
        ];
        let invalid = |e: datafusion::arrow::error::ArrowError| PyValueError::new_err(e.to_string());
        let entries = StructArray::try_new(parts.clone().into(), vec![keys, values], None).map_err(invalid)?;
        let entries_field = Arc::new(Field::new("entries", DataType::Struct(parts.into()), false));
        let there = NullBuffer::from_iter(dicts.iter().map(Option::is_some));
        let maps = MapArray::try_new(entries_field, OffsetBuffer::from_lengths(lengths), entries, Some(there), false);
        let maps: ArrayRef = Arc::new(maps.map_err(invalid)?);
        column::fitted(&maps, &to)
    }

    fn to_python<'py>(&self, py: Python<'py>, values: &ArrayRef) -> PyResult<Values<'py>> {
        let maps = values.as_map();
        let keys = in_python(&self.key).to_python(py, maps.keys())?;
        let values = in_python(&self.value).to_python(py, maps.values())?;
        let offsets = maps.offsets();
        rows::each(py, maps, |at| {
            let dict = PyDict::new(py);
            for entry in offsets[at] as usize..offsets[at + 1] as usize {
                dict.set_item(&keys[entry], &values[entry])?;
            }
            Ok(dict.into_any())
        })
    }
}
