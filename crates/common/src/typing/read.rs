//! Reads a plan. What is not listed here is refused.

use std::collections::HashMap;

use n6k_fusion_protocol::extension::{
    self, COMPAT_SINGLE_ROWS as SINGLE_ROWS, Compat, CteRef, DistinctOn, Granted, MaterializedCte,
};
use n6k_fusion_protocol::pbjson_types::Any;
use n6k_fusion_protocol::provider::{Declared, Error};
use n6k_fusion_protocol::substrait::proto::aggregate_function::AggregationInvocation;
use n6k_fusion_protocol::substrait::proto::expression::cast::FailureBehavior;
use n6k_fusion_protocol::substrait::proto::expression::field_reference::{ReferenceType, RootType};
use n6k_fusion_protocol::substrait::proto::expression::reference_segment::ReferenceType as Segment;
use n6k_fusion_protocol::substrait::proto::expression::subquery::SubqueryType;
use n6k_fusion_protocol::substrait::proto::expression::subquery::set_predicate::PredicateOp;
use n6k_fusion_protocol::substrait::proto::expression::window_function::{Bound as ProtoBound, BoundsType, bound};
use n6k_fusion_protocol::substrait::proto::expression::{
    FieldReference, IfThen, RexType, ScalarFunction, WindowFunction,
};
use n6k_fusion_protocol::substrait::proto::extensions::simple_extension_declaration::MappingType;
use n6k_fusion_protocol::substrait::proto::fetch_rel::{CountMode, OffsetMode};
use n6k_fusion_protocol::substrait::proto::function_argument::ArgType;
use n6k_fusion_protocol::substrait::proto::join_rel::JoinType;
use n6k_fusion_protocol::substrait::proto::read_rel::ReadType;
use n6k_fusion_protocol::substrait::proto::rel::RelType;
use n6k_fusion_protocol::substrait::proto::rel_common::EmitKind;
use n6k_fusion_protocol::substrait::proto::set_rel::SetOp;
use n6k_fusion_protocol::substrait::proto::sort_field::{SortDirection, SortKind};
use n6k_fusion_protocol::substrait::proto::{
    self, AggregateFunction, AggregateRel, AggregationPhase, Expression, ExtensionMultiRel, ExtensionSingleRel,
    FetchRel, FunctionArgument, JoinRel, Plan, ReadRel, Rel, RelCommon, SetRel, SortField, plan_rel,
};

use super::align::{compared, compared_within, together, united};
use super::constant::{cast, constant};
use super::options::{backslashed, bare, check_options, escape_of};
use super::{Aggregate, Bound, Column, Compare, Expr, Is, Join, Key, Node, Relation, Set, Side, Window};
use crate::functions;
use crate::types::{Int, Type, TypeError, of_substrait};

/// The columns of a table, or an error where it may not be read.
type Tables<'a> = dyn Fn(&str, &str) -> Result<Vec<Column>, Error> + 'a;

pub struct Reader<'a> {
    tables: &'a Tables<'a>,
    declared: HashMap<u32, String>,
    /// Those of the queries this one is within, the nearest last.
    outer: Vec<Vec<Column>>,
    /// Those that may be read where it reads now.
    ctes: Vec<(u64, Vec<Column>)>,
}

fn invalid(message: impl Into<String>) -> Error {
    Error::invalid(message)
}

fn missing(what: &str) -> Error {
    invalid(format!("a relation without its {what}"))
}

fn places(mapping: &[i32], width: usize) -> Result<Vec<usize>, Error> {
    let place = |at: &i32| usize::try_from(*at).ok().filter(|at| *at < width);
    let places = mapping.iter().map(place).collect::<Option<Vec<_>>>();
    places.ok_or_else(|| invalid("a relation passes on a column it does not have"))
}

/// `input` with only the columns at `kept`, in that order.
fn projected(input: Relation, kept: &[usize]) -> Relation {
    if kept.iter().copied().eq(0..input.columns.len()) {
        return input;
    }
    let columns: Vec<Column> = kept.iter().map(|at| input.columns[*at].clone()).collect();
    match input.node {
        // Each of its expressions is worked out no more than once.
        Node::Project { input: below, exprs } if kept.iter().enumerate().all(|(i, at)| !kept[..i].contains(at)) => {
            let mut exprs: Vec<Option<Expr>> = exprs.into_iter().map(Some).collect();
            let exprs = kept.iter().map(|at| exprs[*at].take().expect("each is kept once")).collect();
            Relation { columns, node: Node::Project { input: below, exprs } }
        }
        node => {
            let exprs = kept.iter().zip(&columns).map(|(at, column)| Expr::new(column.of.clone(), Is::Column(*at)));
            let exprs = exprs.collect();
            let input = Box::new(Relation { columns: input.columns, node });
            Relation { columns, node: Node::Project { input, exprs } }
        }
    }
}

fn plain(name: &str, of: Type) -> Column {
    Column::new(name, of)
}

impl<'a> Reader<'a> {
    pub fn new(declared: &[Declared], tables: &'a Tables<'a>) -> Self {
        let declared = declared.iter().filter_map(|declared| match declared.mapping_type.as_ref()? {
            MappingType::ExtensionFunction(function) => Some((function.function_anchor, function.name.clone())),
            _ => None,
        });
        Self { tables, declared: declared.collect(), outer: Vec::new(), ctes: Vec::new() }
    }

    /// The one relation of `plan`, its columns as it names them.
    pub fn plan(plan: &Plan, tables: &'a Tables<'a>) -> Result<Relation, Error> {
        let mut relations = plan.relations.iter().filter_map(|relation| relation.rel_type.as_ref());
        let (Some(only), None) = (relations.next(), relations.next()) else {
            return Err(invalid("a plan to read has one relation"));
        };
        let (input, names) = match only {
            plan_rel::RelType::Rel(relation) => (Some(relation), &[][..]),
            plan_rel::RelType::Root(root) => (root.input.as_ref(), &root.names[..]),
        };
        let mut relation = Self::new(&plan.extensions, tables).relation(input.ok_or_else(|| missing("input"))?)?;
        if !names.is_empty() {
            let width = relation.columns.len();
            if names.len() != width {
                return Err(invalid(format!("a plan has {} names for {width} columns", names.len())));
            }
            relation.columns.iter_mut().zip(names).for_each(|(column, name)| column.name.clone_from(name));
        }
        readable(&relation.columns)?;
        Ok(relation)
    }

    fn input(&mut self, input: Option<&Rel>) -> Result<Relation, Error> {
        self.relation(input.ok_or_else(|| missing("input"))?)
    }

    pub fn relation(&mut self, relation: &Rel) -> Result<Relation, Error> {
        let refused = |kind: &str| Err(Error::refused(format!("a {kind} relation")));
        let (common, read) = match relation.rel_type.as_ref() {
            Some(RelType::Read(read)) => (read.common.as_ref(), self.read(read)?),
            Some(RelType::Filter(filter)) => {
                let input = self.input(filter.input.as_deref())?;
                let condition = filter.condition.as_deref();
                let condition = self.expression(condition.ok_or_else(|| missing("condition"))?, &input.columns)?;
                (filter.common.as_ref(), filtered(input, condition))
            }
            Some(RelType::Fetch(fetch)) => (fetch.common.as_ref(), self.fetch(fetch)?),
            Some(RelType::Aggregate(aggregate)) => (aggregate.common.as_ref(), self.aggregate(aggregate)?),
            Some(RelType::Sort(sort)) => {
                let input = self.input(sort.input.as_deref())?;
                let keys = self.keys(&sort.sorts, &input.columns)?;
                let columns = input.columns.clone();
                (sort.common.as_ref(), Relation { columns, node: Node::Sort { input: Box::new(input), keys } })
            }
            Some(RelType::Join(join)) => (join.common.as_ref(), self.join(join)?),
            Some(RelType::Project(project)) => {
                let input = self.input(project.input.as_deref())?;
                let mut columns = input.columns.clone();
                let whole = columns.iter().enumerate();
                let mut exprs: Vec<Expr> =
                    whole.map(|(at, column)| Expr::new(column.of.clone(), Is::Column(at))).collect();
                for expression in &project.expressions {
                    let (expr, unread) = self.any(expression, &input.columns)?;
                    columns.push(Column { name: String::new(), of: expr.of.clone(), unread });
                    exprs.push(expr);
                }
                let node = Node::Project { input: Box::new(input), exprs };
                (project.common.as_ref(), Relation { columns, node })
            }
            Some(RelType::Set(set)) => (set.common.as_ref(), self.set(set)?),
            Some(RelType::Cross(cross)) => {
                let left = self.input(cross.left.as_deref())?;
                let right = self.input(cross.right.as_deref())?;
                (cross.common.as_ref(), joined(Join::Inner, left, right, None))
            }
            Some(RelType::ExtensionSingle(single)) => (single.common.as_ref(), self.extension(single)?),
            Some(RelType::ExtensionMulti(multi)) => (multi.common.as_ref(), self.with(multi)?),
            Some(RelType::ExtensionLeaf(leaf)) => {
                let reference = leaf.detail.as_ref().map(detail::<CteRef>).transpose()?.flatten();
                let CteRef { cte } = reference.ok_or_else(|| missing("input"))?;
                let columns = self.ctes.iter().rev().find(|(number, _)| *number == cte);
                let (_, columns) = columns.ok_or_else(|| invalid("a CTE is read outside its body"))?;
                (leaf.common.as_ref(), Relation { columns: columns.clone(), node: Node::Cte(cte) })
            }
            Some(RelType::Reference(_)) => return refused("reference"),
            Some(RelType::Write(_)) => return refused("write"),
            Some(RelType::Ddl(_)) => return refused("ddl"),
            Some(RelType::Update(_)) => return refused("update"),
            Some(RelType::HashJoin(_)) => return refused("hashJoin"),
            Some(RelType::MergeJoin(_)) => return refused("mergeJoin"),
            Some(RelType::NestedLoopJoin(_)) => return refused("nestedLoopJoin"),
            Some(RelType::Window(_)) => return refused("window"),
            Some(RelType::Exchange(_)) => return refused("exchange"),
            Some(RelType::Expand(_)) => return refused("expand"),
            None => return Err(invalid("a relation that is none")),
        };
        match common {
            Some(RelCommon { emit_kind: Some(EmitKind::Emit(emit)), .. }) => {
                let kept = places(&emit.output_mapping, read.columns.len())?;
                Ok(projected(read, &kept))
            }
            _ => Ok(read),
        }
    }

    fn read(&mut self, read: &ReadRel) -> Result<Relation, Error> {
        let schema = read.base_schema.as_ref().ok_or_else(|| missing("columns"))?;
        let types = schema.r#struct.as_ref().map_or(&[][..], |of| &of.types);
        if types.len() != schema.names.len() {
            return Err(invalid("a read names each of its columns once"));
        }
        let given: Vec<_> = schema.names.iter().zip(types).collect();
        let whole = match &read.read_type {
            Some(ReadType::NamedTable(table)) => {
                let [schema, name] = &table.names[..] else {
                    return Err(Error::refused(format!("the table {:?}", table.names)));
                };
                let own = (self.tables)(schema, name)?;
                let mut columns = Vec::new();
                for (asked, given) in given {
                    let column = own.iter().find(|column| column.name == *asked);
                    let column = column.ok_or_else(|| invalid(format!("{schema}.{name} has no column {asked:?}")))?;
                    // One that is not read as it is has the type its source calls it by.
                    if column.unread.is_none() {
                        let given = of_substrait(given)?;
                        if given != column.of {
                            let own = &column.of;
                            return Err(invalid(format!("column {asked:?} of {schema}.{name} is {own}, not {given}")));
                        }
                    }
                    columns.push(column.clone());
                }
                of_table(schema, name, columns)
            }
            Some(ReadType::VirtualTable(table)) => {
                let columns = given.into_iter().map(|(name, of)| Ok(plain(name, of_substrait(of)?)));
                let columns = columns.collect::<Result<Vec<_>, TypeError>>()?;
                let mut rows = Vec::new();
                for row in &table.expressions {
                    let row = row.fields.iter().map(|value| self.expression(value, &[]));
                    rows.push(row.collect::<Result<Vec<_>, _>>()?);
                }
                #[expect(deprecated)]
                for row in &table.values {
                    rows.push(row.fields.iter().map(constant).collect::<Result<Vec<_>, _>>()?);
                }
                for row in &mut rows {
                    if row.len() != columns.len() {
                        return Err(invalid("a row of values is not as wide as its columns"));
                    }
                    let whole = std::mem::take(row).into_iter().zip(&columns);
                    *row = whole.map(|(value, column)| cast(value, column.of.clone())).collect::<Result<_, _>>()?;
                }
                Relation { columns, node: Node::Values(rows) }
            }
            Some(ReadType::LocalFiles(_)) => return Err(Error::refused("a localFiles relation")),
            Some(ReadType::ExtensionTable(_)) => return Err(Error::refused("an extensionTable relation")),
            Some(ReadType::IcebergTable(_)) => return Err(Error::refused("an icebergTable relation")),
            None => return Err(invalid("a read names no table")),
        };
        let whole = match read.filter.as_deref() {
            Some(filter) => {
                let condition = self.expression(filter, &whole.columns)?;
                filtered(whole, condition)
            }
            None => whole,
        };
        let Some(select) = read.projection.as_ref().and_then(|mask| mask.select.as_ref()) else {
            return Ok(whole);
        };
        if select.struct_items.iter().any(|item| item.child.is_some()) {
            return Err(Error::not_implemented("n6k-fusion does not read parts of a column"));
        }
        let kept: Vec<i32> = select.struct_items.iter().map(|item| item.field).collect();
        let kept = places(&kept, whole.columns.len())?;
        // A table gives the columns it is asked for.
        if let Node::Table { schema, name, .. } = &whole.node {
            return Ok(of_table(schema, name, kept.iter().map(|at| whole.columns[*at].clone()).collect()));
        }
        Ok(projected(whole, &kept))
    }

    #[expect(deprecated)]
    fn fetch(&mut self, fetch: &FetchRel) -> Result<Relation, Error> {
        let input = self.input(fetch.input.as_deref())?;
        let mut number = |of: &Expression| -> Result<Option<i64>, Error> {
            use arrow::array::AsArray;
            use arrow::datatypes::Int64Type;
            let computed = || Error::not_implemented("n6k-fusion does not serve a computed LIMIT or OFFSET");
            match cast(self.expression(of, &[])?, Type::Int(Int::I64))?.is {
                Is::Null => Ok(None),
                Is::Constant(value) => Ok(Some(value.as_primitive::<Int64Type>().value(0))),
                _ => Err(computed()),
            }
        };
        let skip = match &fetch.offset_mode {
            Some(OffsetMode::Offset(skip)) => Some(*skip),
            Some(OffsetMode::OffsetExpr(of)) => number(of)?,
            None => None,
        };
        let count = match &fetch.count_mode {
            // All of them.
            Some(CountMode::Count(-1)) | None => None,
            Some(CountMode::Count(count)) => Some(*count),
            Some(CountMode::CountExpr(of)) => number(of)?,
        };
        let positive = |of: i64| u64::try_from(of).map_err(|_| invalid("a LIMIT or OFFSET that is negative"));
        let (count, skip) = (count.map(positive).transpose()?, positive(skip.unwrap_or_default())?);
        let columns = input.columns.clone();
        Ok(Relation { columns, node: Node::Fetch { input: Box::new(input), count, skip } })
    }

    #[expect(deprecated)]
    fn aggregate(&mut self, aggregate: &AggregateRel) -> Result<Relation, Error> {
        let input = self.input(aggregate.input.as_deref())?;
        let mut keys = Vec::new();
        match &aggregate.groupings[..] {
            [] => {}
            [grouping] if !grouping.grouping_expressions.is_empty() => {
                for key in &grouping.grouping_expressions {
                    keys.push(self.expression(key, &input.columns)?);
                }
            }
            [grouping] => {
                for at in &grouping.expression_references {
                    let key = usize::try_from(*at).ok().and_then(|at| aggregate.grouping_expressions.get(at));
                    let key = key.ok_or_else(|| invalid("a grouping by a key that is not there"))?;
                    keys.push(self.expression(key, &input.columns)?);
                }
            }
            _ => return Err(Error::not_implemented("n6k-fusion does not hand a database grouping sets")),
        }
        keys.iter().try_for_each(|key| key.of.comparable())?;
        let mut measures = Vec::new();
        for measure in &aggregate.measures {
            let call = measure.measure.as_ref().ok_or_else(|| missing("aggregate function"))?;
            measures.push(self.measure(call, measure.filter.as_ref(), &input.columns)?);
        }
        let columns = keys.iter().chain(&measures).map(|expr| plain("", expr.of.clone())).collect();
        Ok(Relation { columns, node: Node::Aggregate { input: Box::new(input), keys, measures } })
    }

    #[expect(deprecated)]
    fn measure(
        &mut self,
        call: &AggregateFunction,
        filter: Option<&Expression>,
        input: &[Column],
    ) -> Result<Expr, Error> {
        whole(call.phase)?;
        let filter = filter.map(|filter| self.expression(filter, input)).transpose()?;
        let distinct = call.invocation == AggregationInvocation::Distinct as i32;
        let name = self.name(call.function_reference)?.to_owned();
        // Whether a value is NULL is all a plain count asks of it.
        let counts = bare(&name) == "count" && !distinct && filter.is_none();
        let untouched: fn(&TypeError) -> bool = if counts { |_| true } else { |_| false };
        let args = self.arguments(&call.arguments, &call.args, input, untouched)?;
        let (name, of) = aggregate_of(&name, &args, distinct, call.output_type.as_ref())?;
        let sorts = self.keys(&call.sorts, input)?;
        Ok(Expr::new(of, Is::Aggregate(Box::new(Aggregate { name, args, distinct, filter, sorts }))))
    }

    fn join(&mut self, join: &JoinRel) -> Result<Relation, Error> {
        if join.post_join_filter.is_some() {
            return Err(Error::not_implemented("n6k-fusion does not serve a join's post_join_filter"));
        }
        let left = self.input(join.left.as_deref())?;
        let right = self.input(join.right.as_deref())?;
        let enhancement = join.advanced_extension.as_ref().and_then(|advanced| advanced.enhancement.as_ref());
        let compat = enhancement.map(|enhancement| {
            detail::<Compat>(enhancement)?.ok_or_else(|| invalid("a join's enhancement is crossing.Compat or nothing"))
        });
        let compat = compat.transpose()?;
        let kind = match join.r#type() {
            JoinType::Inner => Join::Inner,
            JoinType::Left => Join::Left,
            JoinType::Right => Join::Right,
            JoinType::Outer => Join::Full,
            JoinType::LeftSemi => Join::Semi(Side::Left),
            JoinType::RightSemi => Join::Semi(Side::Right),
            JoinType::LeftAnti => Join::Anti(Side::Left),
            JoinType::RightAnti => Join::Anti(Side::Right),
            JoinType::LeftMark => Join::Mark(Side::Left),
            JoinType::RightMark => Join::Mark(Side::Right),
            JoinType::LeftSingle => Join::Single { any: any_single_row(compat.as_ref())? },
            other @ (JoinType::RightSingle | JoinType::Unspecified) => {
                return Err(invalid(format!("a join of the type {}", other.as_str_name())));
            }
        };
        if let Some(compat) = compat.filter(|_| !matches!(kind, Join::Single { .. })) {
            let names: Vec<&str> = compat.options.iter().map(|option| option.name.as_str()).collect();
            return Err(invalid(format!("only a single join takes {}", names.join(", "))));
        }
        let both = [&left.columns[..], &right.columns].concat();
        let on = join.expression.as_deref().map(|on| self.expression(on, &both)).transpose()?;
        Ok(joined(kind, left, right, on))
    }

    fn set(&mut self, set: &SetRel) -> Result<Relation, Error> {
        let (of, all) = match set.op() {
            SetOp::UnionAll => (Set::Union, true),
            SetOp::UnionDistinct => (Set::Union, false),
            SetOp::IntersectionMultiset => (Set::Intersect, false),
            SetOp::IntersectionMultisetAll => (Set::Intersect, true),
            // With one other, that other is all of them.
            SetOp::IntersectionPrimary if set.inputs.len() == 2 => (Set::Intersect, false),
            SetOp::MinusPrimary => (Set::Except, false),
            SetOp::MinusPrimaryAll => (Set::Except, true),
            other => return Err(Error::not_implemented(format!("n6k-fusion does not serve {}", other.as_str_name()))),
        };
        let inputs = set.inputs.iter().map(|input| self.relation(input)).collect::<Result<Vec<_>, _>>()?;
        let width = inputs.first().map(|input| input.columns.len());
        if inputs.len() < 2 || inputs.iter().any(|input| Some(input.columns.len()) != width) {
            return Err(invalid("a set of relations needs two at least, all as wide"));
        }
        let inputs = united(inputs)?;
        let mut columns = inputs[0].columns.clone();
        if of == Set::Union && all {
            for (at, column) in columns.iter_mut().enumerate() {
                column.unread = inputs.iter().find_map(|input| input.columns[at].unread.clone());
                // Its source is not one any more.
                if let Some(unread) = &mut column.unread
                    && let TypeError::AtSource(named) = &unread.error
                {
                    unread.error = TypeError::Unsupported(named.clone());
                }
            }
        } else {
            for input in &inputs {
                readable(&input.columns)?;
                input.columns.iter().try_for_each(|column| column.of.comparable())?;
            }
        }
        Ok(Relation { columns, node: Node::Set { of, all, inputs } })
    }

    fn with(&mut self, multi: &ExtensionMultiRel) -> Result<Relation, Error> {
        let cte = multi.detail.as_ref().map(detail::<MaterializedCte>).transpose()?.flatten();
        let MaterializedCte { cte: number } =
            cte.ok_or_else(|| invalid("an extension relation with several inputs"))?;
        let [definition, body] = &multi.inputs[..] else {
            return Err(invalid("a CTE has a definition and a body"));
        };
        let definition = self.relation(definition)?;
        self.ctes.push((number, definition.columns.clone()));
        let body = self.relation(body);
        self.ctes.pop();
        let body = body?;
        let columns = body.columns.clone();
        Ok(Relation { columns, node: Node::With { number, definition: Box::new(definition), body: Box::new(body) } })
    }

    fn extension(&mut self, single: &ExtensionSingleRel) -> Result<Relation, Error> {
        let says = single.detail.as_ref().ok_or_else(|| missing("detail"))?;
        let input = single.input.as_deref();
        if let Some(distinct) = detail::<DistinctOn>(says)? {
            return self.first_of_each(&distinct, input);
        }
        let granted = detail::<Granted<Expression>>(says)?;
        let Granted { condition } = granted.ok_or_else(|| invalid("an extension relation with one input"))?;
        if !input.is_some_and(|input| matches!(input.rel_type, Some(RelType::Read(_)))) {
            return Err(invalid("a Granted over what is not a read"));
        }
        let input = self.input(input)?;
        let condition = self.expression(&condition, &input.columns)?;
        let columns = input.columns.clone();
        Ok(Relation { columns, node: Node::Granted { input: Box::new(input), condition } })
    }

    fn first_of_each(&mut self, distinct: &DistinctOn, input: Option<&Rel>) -> Result<Relation, Error> {
        let input = self.input(input)?;
        let targets = distinct.targets.iter().map(|target| self.expression(target, &input.columns));
        let partitions = targets.collect::<Result<Vec<_>, _>>()?;
        partitions.iter().try_for_each(|target| target.of.comparable())?;
        let sorts = self.keys(&distinct.sorts, &input.columns)?;
        let (columns, width) = (input.columns.clone(), input.columns.len());
        let number = Type::Int(Int::I64);
        let window = Window {
            name: "row_number".to_owned(),
            args: Vec::new(),
            distinct: false,
            partitions,
            sorts,
            by_rows: true,
            lower: Bound::First,
            upper: Bound::Current,
        };
        let mut exprs: Vec<Expr> =
            columns.iter().enumerate().map(|(at, column)| Expr::new(column.of.clone(), Is::Column(at))).collect();
        exprs.push(Expr::new(number.clone(), Is::Window(Box::new(window))));
        let numbered = Relation {
            columns: [&columns[..], &[plain("", number.clone())]].concat(),
            node: Node::Project { input: Box::new(input), exprs },
        };
        let one = Expr::new(number.clone(), Is::Constant(number.read_constant("1")?));
        let first = Is::Compare(Compare::Equal, Box::new([Expr::new(number, Is::Column(width)), one]));
        let first = filtered(numbered, Expr::new(Type::Boolean, first));
        Ok(projected(first, &(0..width).collect::<Vec<_>>()))
    }

    fn keys(&mut self, sorts: &[SortField], input: &[Column]) -> Result<Vec<Key>, Error> {
        let mut keys = Vec::new();
        for sort in sorts {
            let expr = self.expression(sort.expr.as_ref().ok_or_else(|| missing("sort key"))?, input)?;
            expr.of.comparable()?;
            let direction = match sort.sort_kind {
                Some(SortKind::Direction(direction)) => SortDirection::try_from(direction).ok(),
                Some(SortKind::ComparisonFunctionReference(_)) | None => None,
            };
            let (descending, nulls_first) = match direction {
                Some(SortDirection::AscNullsFirst) => (false, true),
                Some(SortDirection::AscNullsLast) => (false, false),
                Some(SortDirection::DescNullsFirst) => (true, true),
                Some(SortDirection::DescNullsLast) => (true, false),
                Some(SortDirection::Clustered | SortDirection::Unspecified) | None => {
                    return Err(Error::not_implemented("n6k-fusion sorts up or down only"));
                }
            };
            keys.push(Key { expr, descending, nulls_first });
        }
        Ok(keys)
    }

    fn name(&self, anchor: u32) -> Result<&str, Error> {
        let name = self.declared.get(&anchor).map(String::as_str);
        name.ok_or_else(|| invalid("a call of a function the plan does not declare"))
    }

    /// Those of a call, by `arguments` or as older plans have them. `untouched`: which columns not read as they are they
    /// may be.
    fn arguments(
        &mut self,
        arguments: &[FunctionArgument],
        old: &[Expression],
        input: &[Column],
        untouched: fn(&TypeError) -> bool,
    ) -> Result<Vec<Expr>, Error> {
        let read = self.arguments_unread(arguments, old, input, untouched)?;
        Ok(read.into_iter().map(|(expr, _)| expr).collect())
    }

    /// As `arguments`, with why each that is a column not read as it is is not.
    fn arguments_unread(
        &mut self,
        arguments: &[FunctionArgument],
        old: &[Expression],
        input: &[Column],
        untouched: fn(&TypeError) -> bool,
    ) -> Result<Vec<(Expr, Option<TypeError>)>, Error> {
        let mut args = Vec::new();
        for argument in arguments {
            let Some(ArgType::Value(value)) = &argument.arg_type else {
                return Err(Error::not_implemented("n6k-fusion serves no argument that is not a value"));
            };
            args.push(value);
        }
        args.extend(old);
        let read = args.into_iter().map(|value| match self.any(value, input)? {
            (_, Some(unread)) if !untouched(&unread.error) => Err(unreadable(unread)),
            (expr, unread) => Ok((expr, unread.map(|unread| unread.error))),
        });
        read.collect()
    }

    /// `expression`, over a row of `input`.
    pub fn expression(&mut self, expression: &Expression, input: &[Column]) -> Result<Expr, Error> {
        match self.any(expression, input)? {
            (expr, None) => Ok(expr),
            (_, Some(unread)) => Err(unreadable(unread)),
        }
    }

    /// And why it may not be read as it is, if it is a column that may not.
    fn any(
        &mut self,
        expression: &Expression,
        input: &[Column],
    ) -> Result<(Expr, Option<crate::types::ColumnError>), Error> {
        let RexType::Selection(selection) = expression.rex_type.as_ref().ok_or_else(|| invalid("no expression"))?
        else {
            return self.computed(expression, input).map(|expr| (expr, None));
        };
        let steps = match &selection.root_type {
            Some(RootType::RootReference(_)) | None => 0,
            Some(RootType::OuterReference(outer)) => outer.steps_out as usize,
            Some(RootType::Expression(_)) => {
                return Err(Error::not_implemented("n6k-fusion does not hand a database parts of a value"));
            }
            Some(RootType::LambdaParameterReference(_)) => return Err(Error::refused("a lambda")),
        };
        let columns = match self.outer.len().checked_sub(steps) {
            _ if steps == 0 => input,
            Some(at) => &self.outer[at],
            None => return Err(invalid("a column of a query that is not there")),
        };
        let at = field(selection)?;
        let column = columns.get(at).ok_or_else(|| invalid(format!("there is no column {at}")))?;
        let is = if steps == 0 { Is::Column(at) } else { Is::Outer { steps, at } };
        Ok((Expr::new(column.of.clone(), is), column.unread.clone()))
    }

    fn computed(&mut self, expression: &Expression, input: &[Column]) -> Result<Expr, Error> {
        match expression.rex_type.as_ref().ok_or_else(|| invalid("no expression"))? {
            RexType::Literal(literal) => constant(literal),
            RexType::Selection(_) => unreachable!("read by `any`"),
            RexType::ScalarFunction(call) => self.call(call, input),
            RexType::WindowFunction(call) => self.window(call, input),
            RexType::IfThen(case) => self.case(case, input),
            RexType::SwitchExpression(switch) => {
                let value = self.expression(needed(switch.r#match.as_deref())?, input)?;
                let mut compares = vec![value];
                let mut then = Vec::new();
                for clause in &switch.ifs {
                    let when = clause.r#if.as_ref().ok_or_else(|| invalid("a switch without a value"))?;
                    compares.push(constant(when)?);
                    then.push(self.expression(needed(clause.then.as_ref())?, input)?);
                }
                let otherwise = switch.r#else.as_deref().map(|of| self.expression(of, input)).transpose()?;
                let mut compares = compared(compares)?.into_iter();
                let value = compares.next().expect("as many as were given");
                let whens = compares
                    .map(|when| Expr::new(Type::Boolean, Is::Compare(Compare::Equal, Box::new([value.clone(), when]))));
                case_of(whens.collect(), then, otherwise)
            }
            RexType::SingularOrList(list) => {
                let mut all = vec![self.expression(needed(list.value.as_deref())?, input)?];
                for option in &list.options {
                    all.push(self.expression(option, input)?);
                }
                let mut all = compared(all)?;
                let among = all.split_off(1);
                let value = Box::new(all.remove(0));
                Ok(Expr::new(Type::Boolean, Is::In { value, among }))
            }
            RexType::Cast(call) => {
                let to = of_substrait(call.r#type.as_ref().ok_or_else(|| invalid("a cast to no type"))?)?;
                let (value, unread) = self.any(needed(call.input.as_deref())?, input)?;
                if call.failure_behavior() == FailureBehavior::ReturnNull {
                    return Err(Error::not_implemented("n6k-fusion does not hand a database a TRY_CAST"));
                }
                match unread {
                    Some(unread) if matches!(unread.error, TypeError::AtSource(_)) => {
                        Ok(Expr::new(to, Is::CastAtSource(Box::new(value))))
                    }
                    Some(unread) => Err(unreadable(unread)),
                    None => cast(value, to),
                }
            }
            RexType::Subquery(subquery) => {
                let of = subquery.subquery_type.as_ref().ok_or_else(|| invalid("a subquery that is none"))?;
                self.subquery(of, input)
            }
            RexType::MultiOrList(_) => Err(Error::not_implemented("n6k-fusion does not serve an IN of several values")),
            RexType::Nested(_) => Err(Error::not_implemented("n6k-fusion does not hand a database nested values")),
            #[expect(deprecated)]
            RexType::Enum(_) => Err(Error::refused("an enum expression")),
            RexType::DynamicParameter(_) => Err(Error::refused("a parameter")),
            RexType::Lambda(_) | RexType::LambdaInvocation(_) => Err(Error::refused("a lambda")),
        }
    }

    fn subquery(&mut self, of: &SubqueryType, input: &[Column]) -> Result<Expr, Error> {
        let mut within = |of: Option<&Rel>, width: Option<usize>| {
            self.outer.push(input.to_vec());
            let read = self.input(of);
            self.outer.pop();
            let read = read?;
            if width.is_some_and(|width| width != read.columns.len()) {
                return Err(invalid("a subquery used as a value has one column"));
            }
            if width.is_some() {
                readable(&read.columns)?;
            }
            Ok(read)
        };
        match of {
            SubqueryType::Scalar(scalar) => {
                let of = within(scalar.input.as_deref(), Some(1))?;
                Ok(Expr::new(of.columns[0].of.clone(), Is::Scalar(Box::new(of))))
            }
            SubqueryType::InPredicate(predicate) => {
                let among = within(predicate.haystack.as_deref(), Some(1))?;
                let [value] = &predicate.needles[..] else {
                    return Err(Error::not_implemented("n6k-fusion does not serve an IN of several values"));
                };
                let (value, among) = compared_within(self.expression(value, input)?, among)?;
                let (value, among) = (Box::new(value), Box::new(among));
                Ok(Expr::new(Type::Boolean, Is::Within { value, among }))
            }
            SubqueryType::SetPredicate(predicate) if predicate.predicate_op() == PredicateOp::Exists => {
                let of = within(predicate.tuples.as_deref(), None)?;
                Ok(Expr::new(Type::Boolean, Is::Exists(Box::new(of))))
            }
            SubqueryType::SetPredicate(_) => {
                Err(Error::not_implemented("n6k-fusion serves no set predicate but EXISTS"))
            }
            SubqueryType::SetComparison(_) => {
                Err(Error::not_implemented("n6k-fusion does not hand a database an ANY or ALL"))
            }
        }
    }

    fn case(&mut self, case: &IfThen, input: &[Column]) -> Result<Expr, Error> {
        let (mut whens, mut then) = (Vec::new(), Vec::new());
        for clause in &case.ifs {
            let (Some(when), Some(result)) = (&clause.r#if, &clause.then) else {
                return Err(Error::not_implemented("n6k-fusion serves no CASE of a value"));
            };
            whens.push(self.expression(when, input)?);
            then.push(self.expression(result, input)?);
        }
        let otherwise = case.r#else.as_deref().map(|of| self.expression(of, input)).transpose()?;
        case_of(whens, then, otherwise)
    }

    #[expect(deprecated)]
    fn call(&mut self, call: &ScalarFunction, input: &[Column]) -> Result<Expr, Error> {
        let full = self.name(call.function_reference)?.to_owned();
        let name = bare(&full).to_ascii_lowercase();
        check_options(&full, call)?;
        let escape = escape_of(&full, call)?;
        let boolean = |is| Expr::new(Type::Boolean, is);
        let compare = match &*name {
            "equal" => Some(Compare::Equal),
            "not_equal" => Some(Compare::NotEqual),
            "lt" => Some(Compare::Less),
            "lte" => Some(Compare::LessOrEqual),
            "gt" => Some(Compare::Greater),
            "gte" => Some(Compare::GreaterOrEqual),
            "is_distinct_from" => Some(Compare::Distinct),
            "is_not_distinct_from" => Some(Compare::NotDistinct),
            _ => None,
        };
        let untouched: fn(&TypeError) -> bool = match &*name {
            "is_null" | "is_not_null" => |_| true,
            // Its source compares its values as it does its own.
            _ if compare.is_some() => |error| matches!(error, TypeError::AtSource(_)),
            _ => |_| false,
        };
        if let Some(compare) = compare {
            let args = at_source(self.arguments_unread(&call.arguments, &call.args, input, untouched)?);
            let two = <Box<[Expr; 2]>>::try_from(compared(args)?.into_boxed_slice());
            return Ok(boolean(Is::Compare(compare, two.map_err(|_| takes(&name, 2))?)));
        }
        let args = self.arguments(&call.arguments, &call.args, input, untouched)?;
        let one = |args: Vec<Expr>| <[Expr; 1]>::try_from(args).map(|[one]| Box::new(one)).map_err(|_| takes(&name, 1));
        match &*name {
            "and" | "or" if args.is_empty() => Err(takes(&name, 2)),
            "and" => Ok(boolean(Is::And(args))),
            "or" => Ok(boolean(Is::Or(args))),
            "not" => Ok(boolean(Is::Not(one(args)?))),
            "is_null" => Ok(boolean(Is::IsNull(one(args)?))),
            "is_not_null" => Ok(boolean(Is::Not(Box::new(boolean(Is::IsNull(one(args)?)))))),
            "coalesce" => {
                let (args, of) = together(args)?;
                Ok(Expr::new(of.unwrap_or_else(|| of_nulls(&args)), Is::Coalesce(args)))
            }
            "like" => like(call, args, escape),
            _ => called(&name, args, call.output_type.as_ref()),
        }
    }

    #[expect(deprecated)]
    fn window(&mut self, call: &WindowFunction, input: &[Column]) -> Result<Expr, Error> {
        whole(call.phase)?;
        let full = self.name(call.function_reference)?.to_owned();
        let distinct = call.invocation == AggregationInvocation::Distinct as i32;
        let args = self.arguments(&call.arguments, &call.args, input, |_| false)?;
        let lowercase = bare(&full).to_ascii_lowercase();
        let (name, of) = match functions::WINDOWS.iter().find(|name| **name == lowercase) {
            Some(name) => ((*name).to_owned(), window_answers(name, &args)?),
            None => aggregate_of(&full, &args, distinct, call.output_type.as_ref())?,
        };
        let partitions = call.partitions.iter().map(|of| self.expression(of, input)).collect::<Result<Vec<_>, _>>()?;
        partitions.iter().try_for_each(|of| of.of.comparable())?;
        let sorts = self.keys(&call.sorts, input)?;
        let by_rows = match call.bounds_type() {
            BoundsType::Rows => true,
            BoundsType::Range => false,
            BoundsType::Unspecified => sorts.is_empty(),
        };
        let bounded = |of: Option<&ProtoBound>, open: Bound| {
            let rows = |offset: i64| {
                u64::try_from(offset).ok().filter(|n| *n > 0).ok_or_else(|| invalid("a bound that is not positive"))
            };
            Ok::<_, Error>(match of.and_then(|of| of.kind.as_ref()) {
                None | Some(bound::Kind::Unbounded(_)) => open,
                Some(bound::Kind::CurrentRow(_)) => Bound::Current,
                Some(bound::Kind::Preceding(of)) => Bound::Preceding(rows(of.offset)?),
                Some(bound::Kind::Following(of)) => Bound::Following(rows(of.offset)?),
            })
        };
        let lower = bounded(call.lower_bound.as_ref(), Bound::First)?;
        let upper = bounded(call.upper_bound.as_ref(), Bound::Last)?;
        let window = Window { name, args, distinct, partitions, sorts, by_rows, lower, upper };
        Ok(Expr::new(of, Is::Window(Box::new(window))))
    }
}

fn needed(of: Option<&Expression>) -> Result<&Expression, Error> {
    of.ok_or_else(|| invalid("an expression without one of its parts"))
}

fn takes(name: &str, count: usize) -> Error {
    invalid(format!("{name} takes {count} argument{}", if count == 1 { "" } else { "s" }))
}

/// Those compared, each beside a column its source alone reads as the source casts it to that column's type.
fn at_source(args: Vec<(Expr, Option<TypeError>)>) -> Vec<Expr> {
    let named = args.iter().find_map(|(_, unread)| match unread {
        Some(TypeError::AtSource(named)) => Some(named.clone()),
        _ => None,
    });
    let Some(named) = named else { return args.into_iter().map(|(expr, _)| expr).collect() };
    let as_source = |expr: Expr| match expr.of {
        Type::Text => Expr::new(Type::Text, Is::AsAtSource { value: Box::new(expr), named: named.clone() }),
        _ => expr,
    };
    args.into_iter().map(|(expr, unread)| if unread.is_some() { expr } else { as_source(expr) }).collect()
}

fn unreadable(unread: crate::types::ColumnError) -> Error {
    unread.into()
}

/// An error for the first of `columns` that may not be read as it is.
fn readable(columns: &[Column]) -> Result<(), Error> {
    columns.iter().find_map(|column| column.unread.clone()).map_or(Ok(()), |unread| Err(unreadable(unread)))
}

/// `detail` as an `R`; `None` if it is another.
fn detail<R: extension::Relation + serde::de::DeserializeOwned>(detail: &Any) -> Result<Option<R>, Error> {
    if extension::name_of(detail)? != R::NAME {
        return Ok(None);
    }
    extension::read(detail).map(Some)
}

/// The place of the column `selection` is.
fn field(selection: &FieldReference) -> Result<usize, Error> {
    let Some(ReferenceType::DirectReference(segment)) = &selection.reference_type else {
        return Err(Error::not_implemented("n6k-fusion does not hand a database parts of a value"));
    };
    match &segment.reference_type {
        Some(Segment::StructField(field)) if field.child.is_none() => {
            usize::try_from(field.field).map_err(|_| invalid("a column of a negative place"))
        }
        _ => Err(Error::not_implemented("n6k-fusion does not hand a database parts of a value")),
    }
}

/// Of one step, from rows to the answer.
fn whole(phase: i32) -> Result<(), Error> {
    match AggregationPhase::try_from(phase) {
        Ok(AggregationPhase::Unspecified | AggregationPhase::InitialToResult) => Ok(()),
        _ => Err(Error::not_implemented("n6k-fusion serves no part of an aggregate")),
    }
}

/// `compat_single_rows`: whether any one of the right rows a left row meets will do, as with DuckDB's
/// `scalar_subquery_error_on_multiple_rows = false`, in place of an error.
fn any_single_row(compat: Option<&Compat>) -> Result<bool, Error> {
    let mut any = false;
    for option in compat.into_iter().flat_map(|compat| &compat.options) {
        if option.name != SINGLE_ROWS {
            return Err(invalid(format!("a single join takes no option {:?}", option.name)));
        }
        any = match &option.preference[..] {
            [value] if value == "error" => false,
            [value] if value == "any" => true,
            values => {
                let said = format!("n6k-fusion does not do {SINGLE_ROWS} {}", values.join(", "));
                return Err(Error::not_implemented(said));
            }
        };
    }
    Ok(any)
}

fn of_table(schema: &str, name: &str, columns: Vec<Column>) -> Relation {
    let names = columns.iter().map(|column| column.name.clone()).collect();
    let node = Node::Table { schema: schema.to_owned(), name: name.to_owned(), columns: names };
    Relation { columns, node }
}

fn filtered(input: Relation, condition: Expr) -> Relation {
    let columns = input.columns.clone();
    Relation { columns, node: Node::Filter { input: Box::new(input), condition } }
}

fn joined(kind: Join, left: Relation, right: Relation, on: Option<Expr>) -> Relation {
    let columns = match kind {
        Join::Inner | Join::Left | Join::Right | Join::Full | Join::Single { .. } => {
            [&left.columns[..], &right.columns].concat()
        }
        Join::Semi(Side::Left) | Join::Anti(Side::Left) => left.columns.clone(),
        Join::Semi(Side::Right) | Join::Anti(Side::Right) => right.columns.clone(),
        Join::Mark(side) => {
            let kept = if side == Side::Left { &left.columns } else { &right.columns };
            [&kept[..], &[plain("mark", Type::Boolean)]].concat()
        }
    };
    Relation { columns, node: Node::Join { kind, left: Box::new(left), right: Box::new(right), on } }
}

/// The type of what is one of `nulls`: that which any is said to be of.
fn of_nulls(nulls: &[Expr]) -> Type {
    nulls.iter().map(|null| &null.of).find(|of| **of != Type::Null).cloned().unwrap_or(Type::Null)
}

fn case_of(whens: Vec<Expr>, then: Vec<Expr>, otherwise: Option<Expr>) -> Result<Expr, Error> {
    if whens.is_empty() {
        return Err(invalid("a CASE without a condition"));
    }
    let otherwise_there = otherwise.is_some();
    let (mut results, of) = together(then.into_iter().chain(otherwise).collect())?;
    let of = of.unwrap_or_else(|| of_nulls(&results));
    let otherwise = if otherwise_there { results.pop().map(Box::new) } else { None };
    let whens = whens.into_iter().zip(results).collect();
    Ok(Expr::new(of, Is::Case { whens, otherwise }))
}

fn like(call: &ScalarFunction, args: Vec<Expr>, escape: Option<char>) -> Result<Expr, Error> {
    use arrow::array::{ArrayRef, AsArray, StringArray};
    let of = call.options.iter().find(|option| option.name.eq_ignore_ascii_case("case_sensitivity"));
    if of.is_some_and(|of| !of.preference.iter().any(|value| value.eq_ignore_ascii_case("CASE_SENSITIVE"))) {
        return Err(Error::not_implemented("n6k-fusion does not hand a database an ILIKE"));
    }
    let types: Vec<Type> = args.iter().map(|arg| arg.of.clone()).collect();
    if functions::listed("~~", &types).is_none() {
        return Err(not_served("~~", &types));
    }
    let [value, pattern] = <[Expr; 2]>::try_from(args).map_err(|_| takes("like", 2))?;
    let (pattern, plain) = match &pattern.is {
        Is::Constant(held) => {
            let written = backslashed(held.as_string::<i32>().value(0), escape)?;
            let written: ArrayRef = std::sync::Arc::new(StringArray::from(vec![written]));
            (Expr::new(Type::Text, Is::Constant(written)), false)
        }
        _ if escape == Some('\\') => (pattern, false),
        _ if escape.is_none() => (pattern, true),
        _ => {
            let said = "n6k-fusion serves a LIKE with an escape character other than \\ only on a constant pattern";
            return Err(Error::not_implemented(said));
        }
    };
    let (value, pattern) = (Box::new(value), Box::new(pattern));
    Ok(Expr::new(Type::Boolean, Is::Like { value, pattern, plain }))
}

fn not_served(name: &str, types: &[Type]) -> Error {
    let said = types.iter().map(Type::to_string).collect::<Vec<_>>().join(", ");
    Error::not_implemented(format!("n6k-fusion does not serve the function {name}({said})"))
}

/// Its name in `functions`, or its own, and what it answers: what `functions` says, or else its plan.
fn typed(name: &str, args: &[Expr], planned: Option<&proto::Type>) -> Result<(String, Type), Error> {
    let types: Vec<Type> = args.iter().map(|arg| arg.of.clone()).collect();
    let listed = functions::of_substrait(name);
    if let Some(of) = listed.and_then(|name| functions::answers(name, &types)) {
        return Ok((listed.unwrap_or(name).to_owned(), of));
    }
    let name = listed.map_or_else(|| name.to_ascii_lowercase(), str::to_owned);
    // `/` of others than those listed is not DuckDB's, which is of fractions.
    match planned.filter(|_| name != "/") {
        Some(of) => Ok((name, of_substrait(of)?)),
        None => Err(not_served(&name, &types)),
    }
}

const AGGREGATES: [&str; 5] = ["count", "sum", "avg", "min", "max"];

fn called(name: &str, args: Vec<Expr>, planned: Option<&proto::Type>) -> Result<Expr, Error> {
    let (name, of) = typed(name, &args, planned)?;
    if AGGREGATES.contains(&&*name) {
        return Err(invalid(format!("{name} of one row")));
    }
    Ok(Expr::new(of, Is::Call { name, args }))
}

fn aggregate_of(
    name: &str,
    args: &[Expr],
    distinct: bool,
    planned: Option<&proto::Type>,
) -> Result<(String, Type), Error> {
    let (name, of) = typed(bare(name), args, planned)?;
    if functions::functions().iter().any(|of| of.datafusion == name) && !AGGREGATES.contains(&&*name) {
        return Err(invalid(format!("{name} of many rows")));
    }
    if distinct || matches!(&*name, "min" | "max") {
        args.iter().try_for_each(|arg| arg.of.comparable())?;
    }
    Ok((name, of))
}

/// What one of `functions::WINDOWS` answers.
fn window_answers(name: &str, args: &[Expr]) -> Result<Type, Error> {
    let first = || args.first().map(|arg| arg.of.clone()).ok_or_else(|| takes(name, 1));
    Ok(match name {
        "row_number" | "rank" | "dense_rank" | "ntile" => Type::Int(Int::I64),
        "percent_rank" | "cume_dist" => Type::Float(crate::types::Float::F64),
        _ => first()?,
    })
}
