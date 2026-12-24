//! A grant's filter as a `Granted`, which the provider beneath applies to a read of its table.

use arrow::datatypes::Schema;
use n6k_fusion_common::types::{Column, Columns, Type, to_substrait};
use n6k_fusion_protocol::extension::{self, Relation as _};
use n6k_fusion_protocol::provider::{Declared, Error, ErrorKind, ROW_ID, Table};
use n6k_fusion_protocol::substrait::proto::expression::field_reference::{ReferenceType, RootReference, RootType};
use n6k_fusion_protocol::substrait::proto::expression::mask_expression::{StructItem, StructSelect};
use n6k_fusion_protocol::substrait::proto::expression::reference_segment::{self, StructField};
use n6k_fusion_protocol::substrait::proto::expression::{
    FieldReference, MaskExpression, ReferenceSegment, RexType, ScalarFunction,
};
use n6k_fusion_protocol::substrait::proto::extensions::simple_extension_declaration::{ExtensionFunction, MappingType};
use n6k_fusion_protocol::substrait::proto::function_argument::ArgType;
use n6k_fusion_protocol::substrait::proto::read_rel::{NamedTable, ReadType};
use n6k_fusion_protocol::substrait::proto::rel::RelType;
use n6k_fusion_protocol::substrait::proto::rel_common::{Emit, EmitKind};
use n6k_fusion_protocol::substrait::proto::r#type;
use n6k_fusion_protocol::substrait::proto::{
    Expression, ExtensionSingleRel, FilterRel, FunctionArgument, NamedStruct, ProjectRel, ReadRel, Rel, RelCommon,
};
use n6k_fusion_scan::Expr;
use n6k_fusion_scan::grants::in_plan;

/// What `table` has, its `ROW_ID` too.
pub fn columns_of(table: &Table) -> Columns {
    let mut columns: Vec<Column> = Columns::try_from(table.columns.as_ref())
        .unwrap_or_else(|_| Columns::of_table(&table.columns))
        .iter()
        .cloned()
        .collect();
    if table.row_ids {
        columns.push(Column::new(ROW_ID, Type::Int(n6k_fusion_common::types::Int::I64), true));
    }
    Columns::new(columns)
}

pub fn schema_of(columns: &Columns) -> NamedStruct {
    // One that is not read as it is, is held as text.
    let types = columns.iter().map(|column| to_substrait(&column.data_type));
    let r#struct = r#type::Struct { types: types.collect(), ..Default::default() };
    NamedStruct { names: columns.iter().map(|column| column.name.clone()).collect(), r#struct: Some(r#struct) }
}

/// A read of all of the table `names`, whose columns are `columns`. A row id among them is read as a client reads it: not
/// named, but selected one place past the last that is.
pub fn read(names: Vec<String>, columns: &Columns) -> Rel {
    let table = NamedTable { names, advanced_extension: None };
    let named = Columns::new(columns.iter().filter(|column| column.name != ROW_ID).cloned().collect());
    let projection = (named.iter().count() < columns.iter().count()).then(|| {
        let item = |at: usize| StructItem { field: i32::try_from(at).expect("a table has fewer columns"), child: None };
        let select = StructSelect { struct_items: (0..columns.iter().count()).map(item).collect() };
        MaskExpression { select: Some(select), maintain_singular_struct: false }
    });
    let read = ReadRel {
        base_schema: Some(schema_of(&named)),
        projection,
        read_type: Some(ReadType::NamedTable(table)),
        ..ReadRel::default()
    };
    Rel { rel_type: Some(RelType::Read(Box::new(read))) }
}

pub fn passed(at: usize) -> Expression {
    let field = StructField { field: i32::try_from(at).expect("a table has fewer columns"), child: None };
    let segment =
        ReferenceSegment { reference_type: Some(reference_segment::ReferenceType::StructField(field.into())) };
    let selection = FieldReference {
        reference_type: Some(ReferenceType::DirectReference(segment)),
        root_type: Some(RootType::RootReference(RootReference {})),
    };
    Expression { rex_type: Some(RexType::Selection(Box::new(selection))) }
}

/// Of `input`, of `width` columns, those at `places`.
pub fn select(input: Rel, width: usize, places: &[usize]) -> Rel {
    let mapping = (width..width + places.len()).map(|at| i32::try_from(at).expect("a table has fewer columns"));
    let emit = EmitKind::Emit(Emit { output_mapping: mapping.collect() });
    let project = ProjectRel {
        common: Some(RelCommon { emit_kind: Some(emit), ..RelCommon::default() }),
        input: Some(Box::new(input)),
        expressions: places.iter().copied().map(passed).collect(),
        ..ProjectRel::default()
    };
    Rel { rel_type: Some(RelType::Project(Box::new(project))) }
}

/// A grant's filter as a `Granted`, for a table's own provider to apply.
pub struct Condition {
    condition: Expression,
    table: Table,
}

impl Condition {
    /// `filter` on the rows of `table`, whose functions are added to `declared`; `None` where a plan cannot say it.
    pub fn new(filter: &Expr, table: &Table, declared: &mut Vec<Declared>) -> Option<Self> {
        let columns = columns_of(table);
        let schema: &Schema = columns.arrow();
        let (condition, own) = in_plan(filter, schema)?;
        let anchor = |declared: &Declared| match &declared.mapping_type {
            Some(MappingType::ExtensionFunction(function)) => Some(function.function_anchor),
            _ => None,
        };
        let first = declared.iter().filter_map(anchor).max().unwrap_or_default().checked_add(1)?;
        let mut said = serde_json::to_value(condition).ok()?;
        renumber(&mut said, first)?;
        for mut function in own {
            if let Some(MappingType::ExtensionFunction(function)) = &mut function.mapping_type {
                function.function_anchor = function.function_anchor.checked_add(first)?;
            }
            declared.push(function);
        }
        Some(Self { condition: serde_json::from_value(said).ok()?, table: table.clone() })
    }

    /// `granted`, a `Granted` over a read of its table, of only the rows that meet this too. `and` is the anchor of that
    /// function.
    pub fn within(&self, granted: &mut ExtensionSingleRel, and: u32) -> Result<(), Error> {
        let detail = granted.detail.as_ref().ok_or_else(|| Error::invalid("a Granted without a condition"))?;
        let outer: extension::Granted<Expression> = extension::read(detail)?;
        let argument = |value: Expression| FunctionArgument { arg_type: Some(ArgType::Value(value)) };
        let boolean = serde_json::from_value(serde_json::json!({ "bool": { "nullability": "NULLABILITY_NULLABLE" } }))
            .map_err(|e| Error::new(ErrorKind::Internal, e.to_string()))?;
        let both = ScalarFunction {
            function_reference: and,
            arguments: vec![argument(outer.condition), argument(self.condition.clone())],
            output_type: Some(boolean),
            ..ScalarFunction::default()
        };
        let both = Expression { rex_type: Some(RexType::ScalarFunction(both)) };
        granted.detail = Some(extension::Granted { condition: both }.any());
        Ok(())
    }

    /// `read`, of only the rows that meet it: nothing else of `read` runs on another.
    pub fn over(&self, read: &ReadRel) -> Result<Rel, Error> {
        let names = read.base_schema.iter().flat_map(|schema| &schema.names);
        // What a plan is said as names it only where it is read.
        let row_id = names.clone().any(|name| name == ROW_ID);
        let columns = columns_of(&self.table);
        let columns = Columns::new(columns.iter().filter(|column| row_id || column.name != ROW_ID).cloned().collect());
        let width = columns.iter().count();
        let all = match &read.read_type {
            Some(ReadType::NamedTable(table)) => self::read(table.names.clone(), &columns),
            _ => return Err(Error::invalid("a Granted over what is not a table")),
        };
        let granted = extension::Granted { condition: self.condition.clone() };
        let granted = ExtensionSingleRel { common: None, input: Some(Box::new(all)), detail: Some(granted.any()) };
        let granted = Rel { rel_type: Some(RelType::ExtensionSingle(Box::new(granted))) };
        let place = |name: &String| {
            let place = columns.iter().position(|column| column.name == *name);
            place.ok_or_else(|| Error::invalid(format!("{} has no column {name:?}", self.table.name)))
        };
        let places = names.map(place).collect::<Result<Vec<_>, _>>()?;
        let mut shown = select(granted, width, &places);
        if let Some(filter) = &read.filter {
            let filter =
                FilterRel { input: Some(Box::new(shown)), condition: Some(filter.clone()), ..FilterRel::default() };
            shown = Rel { rel_type: Some(RelType::Filter(Box::new(filter))) };
        }
        let mask = read.projection.as_ref().and_then(|mask| mask.select.as_ref());
        Ok(match mask {
            None => shown,
            Some(mask) => {
                let kept = mask.struct_items.iter().map(|item| usize::try_from(item.field).ok());
                let kept = kept.collect::<Option<Vec<_>>>().filter(|kept| kept.iter().all(|at| *at < places.len()));
                let kept = kept.ok_or_else(|| Error::invalid("a read of a column it does not have"))?;
                select(shown, places.len(), &kept)
            }
        })
    }
}

/// The anchor of `and` in `declared`, which it is added to if it is not there.
pub fn and_in(declared: &mut Vec<Declared>) -> u32 {
    let anchor = |declared: &Declared| match &declared.mapping_type {
        Some(MappingType::ExtensionFunction(function)) => Some((function.function_anchor, function.name == "and")),
        _ => None,
    };
    if let Some((and, _)) = declared.iter().filter_map(anchor).find(|(_, is_and)| *is_and) {
        return and;
    }
    let next = declared.iter().filter_map(anchor).map(|(at, _)| at).max().map_or(0, |last| last + 1);
    let function =
        ExtensionFunction { extension_urn_reference: u32::MAX, function_anchor: next, name: "and".to_owned() };
    declared.push(Declared { mapping_type: Some(MappingType::ExtensionFunction(function)) });
    next
}

/// Adds `by` to the number of each function called.
fn renumber(said: &mut serde_json::Value, by: u32) -> Option<()> {
    match said {
        serde_json::Value::Object(map) => {
            if let Some(serde_json::Value::Object(call)) = map.get_mut("scalarFunction") {
                // One left out is 0.
                let number = call.get("functionReference").map_or(Some(0), serde_json::Value::as_u64)?;
                call.insert("functionReference".to_owned(), u32::try_from(number).ok()?.checked_add(by)?.into());
            }
            map.values_mut().try_for_each(|value| renumber(value, by))
        }
        serde_json::Value::Array(all) => all.iter_mut().try_for_each(|value| renumber(value, by)),
        _ => Some(()),
    }
}
