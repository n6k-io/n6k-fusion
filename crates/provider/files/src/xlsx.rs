use std::io::Cursor;
use std::sync::Arc;

use bytes::Bytes;

use calamine::{Data, Reader, Xlsx, XlsxError};
use datafusion::arrow::array::{
    ArrayRef, BooleanArray, Date32Array, Float64Array, Int64Array, StringArray, TimestampMicrosecondArray,
};
use datafusion::arrow::datatypes::{ArrowTimestampType, Date32Type, Field, Schema, TimestampMicrosecondType};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::datasource::MemTable;

/// A sheet, `sheet` or the first, whose first row names its columns.
pub fn read(file: Bytes, sheet: Option<&str>) -> Result<MemTable, String> {
    let mut book = Xlsx::new(Cursor::new(file)).map_err(|e: XlsxError| e.to_string())?;
    let names = book.sheet_names();
    let sheet = match sheet {
        Some(sheet) if names.iter().any(|name| name == sheet) => sheet.to_owned(),
        Some(sheet) => return Err(format!("it has no sheet {sheet:?}, only {names:?}")),
        None => names.first().cloned().ok_or("it has no sheets")?,
    };
    let range = book.worksheet_range(&sheet).map_err(|e| format!("sheet {sheet:?}: {e}"))?;
    let mut rows = range.rows();
    let header = rows.next().ok_or_else(|| format!("sheet {sheet:?} is empty"))?;
    let rows: Vec<&[Data]> = rows.collect();

    let mut fields: Vec<Field> = Vec::new();
    let mut arrays = Vec::new();
    for (at, named) in header.iter().enumerate() {
        if *named == Data::Empty {
            return Err(format!("sheet {sheet:?}: column {} has no name in the first row", at + 1));
        }
        let name = text(named);
        if fields.iter().any(|field| *field.name() == name) {
            return Err(format!("sheet {sheet:?}: two columns are named {name:?}"));
        }
        let values = column(&rows.iter().map(|row| row.get(at).unwrap_or(&Data::Empty)).collect::<Vec<_>>());
        fields.push(Field::new(name, values.data_type().clone(), true));
        arrays.push(values);
    }
    let schema = Arc::new(Schema::new(fields));
    let batch = RecordBatch::try_new(Arc::clone(&schema), arrays).map_err(|e| e.to_string())?;
    MemTable::try_new(schema, vec![vec![batch]]).map_err(|e| e.to_string())
}

/// Of the one type every value is of, or text.
fn column(cells: &[&Data]) -> ArrayRef {
    let values = || cells.iter().map(|cell| (**cell != Data::Empty).then_some(*cell));
    let present: Vec<&Data> = values().flatten().collect();
    if present.is_empty() {
        return Arc::new(StringArray::new_null(cells.len()));
    }
    if present.iter().all(|cell| matches!(cell, Data::Bool(_))) {
        let bools = values().map(|cell| cell.map(|cell| matches!(cell, Data::Bool(true))));
        return Arc::new(bools.collect::<BooleanArray>());
    }
    if present.iter().all(|cell| whole(cell).is_some()) {
        return Arc::new(values().map(|cell| cell.and_then(whole)).collect::<Int64Array>());
    }
    if present.iter().all(|cell| number(cell).is_some()) {
        return Arc::new(values().map(|cell| cell.and_then(number)).collect::<Float64Array>());
    }
    if present.iter().all(|cell| moment(cell).is_some()) {
        let moments = || values().map(|cell| cell.and_then(moment));
        if moments().flatten().all(|at| at.time() == chrono::NaiveTime::MIN) {
            return Arc::new(
                moments().map(|at| at.map(|at| Date32Type::from_naive_date(at.date()))).collect::<Date32Array>(),
            );
        }
        let micros = moments().map(|at| at.and_then(|at| TimestampMicrosecondType::from_naive_datetime(at, None)));
        return Arc::new(micros.collect::<TimestampMicrosecondArray>());
    }
    Arc::new(values().map(|cell| cell.map(text)).collect::<StringArray>())
}

fn number(cell: &Data) -> Option<f64> {
    match cell {
        Data::Float(value) => Some(*value),
        #[allow(clippy::cast_precision_loss)]
        Data::Int(value) => Some(*value as f64),
        _ => None,
    }
}

/// A float only where it is one exactly.
fn whole(cell: &Data) -> Option<i64> {
    const LIMIT: f64 = 9_223_372_036_854_775_808.0;
    match cell {
        Data::Int(value) => Some(*value),
        #[allow(clippy::cast_possible_truncation)]
        Data::Float(value) if value.fract() == 0.0 && (-LIMIT..LIMIT).contains(value) => Some(*value as i64),
        _ => None,
    }
}

fn moment(cell: &Data) -> Option<chrono::NaiveDateTime> {
    match cell {
        Data::DateTime(at) if at.is_datetime() => at.as_datetime(),
        _ => None,
    }
}

fn text(cell: &Data) -> String {
    moment(cell).map_or_else(|| cell.to_string(), |at| at.to_string())
}
