//! What a plan names, wherever in it: a subquery's tables are its plan's too. What is not known here is refused, so that
//! nothing a plan reaches goes unseen.

use std::collections::HashMap;

use pbjson_types::Any;
use substrait::proto::expression::field_reference::RootType;
use substrait::proto::expression::literal::LiteralType;
use substrait::proto::expression::nested::NestedType;
use substrait::proto::expression::subquery::SubqueryType;
use substrait::proto::expression::{Literal, RexType, SwitchExpression};
use substrait::proto::extensions::AdvancedExtension;
use substrait::proto::extensions::simple_extension_declaration::MappingType;
use substrait::proto::fetch_rel::{CountMode, OffsetMode};
use substrait::proto::function_argument::ArgType;
use substrait::proto::read_rel::ReadType;
use substrait::proto::rel::RelType;
use substrait::proto::sort_field::SortKind;
use substrait::proto::r#type::{self, Kind};
use substrait::proto::{
    AggregateFunction, Expression, FunctionArgument, Plan, ReadRel, Rel, RelCommon, SortField, Type, plan_rel,
};

use crate::extension::{self, AsOfJoin, Compat, CteRef, DistinctOn, Granted, MaterializedCte, Pivot, Relation};
use crate::provider::{Declared, Error, Write};

/// Those a provider may be sent, by `SUPPORTS`' names. The last is of whoever narrows what a read gives.
pub const RELATIONS: &[&str] = &[
    "read",
    "filter",
    "fetch",
    "aggregate",
    "sort",
    "join",
    "project",
    "set",
    "cross",
    "crossing.MaterializedCte",
    "crossing.CteRef",
    "crossing.DistinctOn",
    "crossing.Compat",
    "crossing.Granted",
];

/// Each once, but for the tables.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Uses {
    /// As the plan names each.
    pub tables: Vec<Vec<String>>,
    /// By Substrait's names, and crossing's own as `crossing.<Name>`.
    pub relations: Vec<String>,
    /// As the plan declares them, of those it calls.
    pub functions: Vec<String>,
    /// Of the columns it reads, its casts and its constants.
    pub types: Vec<Type>,
    /// The options its calls state, by name.
    pub options: Vec<String>,
    /// Whether it reads what is outside it: a row of a query it is within, or a CTE.
    pub open: bool,
}

/// The names a table's read has of it.
pub fn names(read: &mut ReadRel) -> &mut Vec<String> {
    match &mut read.read_type {
        Some(ReadType::NamedTable(table)) => &mut table.names,
        _ => unreachable!("a table's"),
    }
}

/// What `plan` uses. `table` is given the read of each table, and may change it: the types are of its columns then, and
/// the name as it was.
pub fn walk(plan: &mut Plan, table: impl FnMut(&mut ReadRel)) -> Result<Uses, Error> {
    let mut walk = Walk::new(&plan.extensions, table);
    for relation in &mut plan.relations {
        let input = match &mut relation.rel_type {
            Some(plan_rel::RelType::Rel(relation)) => Some(relation),
            Some(plan_rel::RelType::Root(root)) => root.input.as_mut(),
            None => None,
        };
        walk.relation(input.ok_or_else(|| Error::invalid("a plan without a relation"))?)?;
    }
    Ok(walk.uses)
}

/// `walk`, of one relation that calls the functions `declared`.
pub fn walk_relation(rel: &mut Rel, declared: &[Declared], table: impl FnMut(&mut ReadRel)) -> Result<Uses, Error> {
    let mut walk = Walk::new(declared, table);
    walk.relation(rel)?;
    Ok(walk.uses)
}

/// Whether each relation of `rel` is looked into, those of its subqueries too: `each` is given one before what is below
/// it, and may put another in its place. What it answers no to is left as it is, and is not of what this says is used.
pub fn cut(
    rel: &mut Rel,
    declared: &[Declared],
    each: &mut dyn FnMut(&mut Rel) -> Result<bool, Error>,
) -> Result<Uses, Error> {
    let mut walk = Walk::new(declared, |_: &mut ReadRel| {});
    walk.each = Some(each);
    walk.relation(rel)?;
    Ok(walk.uses)
}

/// What `expression` uses, over a row that is there.
pub fn walk_expression(expression: &mut Expression, declared: &[Declared]) -> Result<Uses, Error> {
    let mut walk = Walk::new(declared, |_: &mut ReadRel| {});
    walk.expression(expression)?;
    Ok(walk.uses)
}

/// What the expressions of `write` use, which may reach no table.
pub fn walk_write(write: &mut Write, declared: &[Declared]) -> Result<Uses, Error> {
    let mut walk = Walk::new(declared, |_: &mut ReadRel| {});
    walk.maybe(write.condition.as_mut())?;
    walk.each(&mut write.values)?;
    for clause in &mut write.actions {
        walk.maybe(clause.condition.as_mut())?;
        walk.each(&mut clause.values)?;
    }
    match walk.uses.tables.first() {
        Some(names) => Err(Error::refused(format!("the table {names:?}"))),
        None => Ok(walk.uses),
    }
}

/// Given each relation, before what is below it: whether to look into that.
type Each<'a> = dyn FnMut(&mut Rel) -> Result<bool, Error> + 'a;

struct Walk<'a, N> {
    declared: HashMap<u32, String>,
    /// The type DataFusion gives a NULL, which it names only where it is declared.
    null: Option<u32>,
    uses: Uses,
    table: N,
    each: Option<&'a mut Each<'a>>,
    /// How many queries it is within.
    depth: usize,
    /// Those that may be read where it is.
    ctes: Vec<u64>,
}

fn once<T: PartialEq>(all: &mut Vec<T>, new: T) {
    if !all.contains(&new) {
        all.push(new);
    }
}

/// An enhancement changes what its relation means.
fn plain(of: &str, advanced: Option<&AdvancedExtension>) -> Result<(), Error> {
    match advanced.and_then(|advanced| advanced.enhancement.as_ref()) {
        Some(_) => Err(Error::not_implemented(format!("n6k-fusion reads no enhancement of a {of}"))),
        None => Ok(()),
    }
}

impl<N: FnMut(&mut ReadRel)> Walk<'_, N> {
    fn new(declared: &[Declared], table: N) -> Self {
        let null = declared.iter().find_map(|declared| match declared.mapping_type.as_ref()? {
            MappingType::ExtensionType(of) if of.name == "null" => Some(of.type_anchor),
            _ => None,
        });
        let declared = declared.iter().filter_map(|declared| match declared.mapping_type.as_ref()? {
            MappingType::ExtensionFunction(function) => Some((function.function_anchor, function.name.clone())),
            _ => None,
        });
        let declared = declared.collect();
        Self { declared, null, uses: Uses::default(), table, each: None, depth: 0, ctes: Vec::new() }
    }

    fn common(&mut self, of: &str, common: Option<&RelCommon>, own: Option<&AdvancedExtension>) -> Result<(), Error> {
        once(&mut self.uses.relations, of.to_owned());
        plain(of, common.and_then(|common| common.advanced_extension.as_ref()))?;
        plain(of, own)
    }

    fn input(&mut self, input: Option<&mut Box<Rel>>) -> Result<(), Error> {
        self.relation(input.ok_or_else(|| Error::invalid("a relation without its input"))?)
    }

    fn relation(&mut self, relation: &mut Rel) -> Result<(), Error> {
        if let Some(each) = &mut self.each
            && !each(relation)?
        {
            return Ok(());
        }
        let refused = |kind: &str| Err(Error::refused(format!("a {kind} relation")));
        match relation.rel_type.as_mut() {
            Some(RelType::Read(read)) => self.read(read),
            Some(RelType::Filter(filter)) => {
                self.common("filter", filter.common.as_ref(), filter.advanced_extension.as_ref())?;
                self.input(filter.input.as_mut())?;
                self.maybe(filter.condition.as_deref_mut())
            }
            #[expect(deprecated)]
            Some(RelType::Fetch(fetch)) => {
                self.common("fetch", fetch.common.as_ref(), fetch.advanced_extension.as_ref())?;
                self.input(fetch.input.as_mut())?;
                match &mut fetch.offset_mode {
                    Some(OffsetMode::OffsetExpr(offset)) => self.expression(offset)?,
                    Some(OffsetMode::Offset(_)) | None => {}
                }
                match &mut fetch.count_mode {
                    Some(CountMode::CountExpr(count)) => self.expression(count),
                    Some(CountMode::Count(_)) | None => Ok(()),
                }
            }
            #[expect(deprecated)]
            Some(RelType::Aggregate(aggregate)) => {
                self.common("aggregate", aggregate.common.as_ref(), aggregate.advanced_extension.as_ref())?;
                self.input(aggregate.input.as_mut())?;
                self.each(&mut aggregate.grouping_expressions)?;
                for grouping in &mut aggregate.groupings {
                    self.each(&mut grouping.grouping_expressions)?;
                }
                for measure in &mut aggregate.measures {
                    if let Some(call) = &mut measure.measure {
                        self.aggregate(call)?;
                    }
                    self.maybe(measure.filter.as_mut())?;
                }
                Ok(())
            }
            Some(RelType::Sort(sort)) => {
                self.common("sort", sort.common.as_ref(), sort.advanced_extension.as_ref())?;
                self.input(sort.input.as_mut())?;
                self.sorts(&mut sort.sorts)
            }
            Some(RelType::Join(join)) => {
                self.common("join", join.common.as_ref(), None)?;
                if let Some(compat) = join.advanced_extension.as_ref().and_then(|a| a.enhancement.as_ref()) {
                    if extension::name_of(compat)? != Compat::NAME {
                        return Err(Error::invalid("a join's enhancement is crossing.Compat or nothing"));
                    }
                    once(&mut self.uses.relations, format!("crossing.{}", Compat::NAME));
                }
                self.input(join.left.as_mut())?;
                self.input(join.right.as_mut())?;
                self.maybe(join.expression.as_deref_mut())?;
                self.maybe(join.post_join_filter.as_deref_mut())
            }
            Some(RelType::Project(project)) => {
                self.common("project", project.common.as_ref(), project.advanced_extension.as_ref())?;
                self.input(project.input.as_mut())?;
                self.each(&mut project.expressions)
            }
            Some(RelType::Set(set)) => {
                self.common("set", set.common.as_ref(), set.advanced_extension.as_ref())?;
                set.inputs.iter_mut().try_for_each(|input| self.relation(input))
            }
            Some(RelType::Cross(cross)) => {
                self.common("cross", cross.common.as_ref(), cross.advanced_extension.as_ref())?;
                self.input(cross.left.as_mut())?;
                self.input(cross.right.as_mut())
            }
            Some(RelType::ExtensionSingle(single)) => {
                self.extension(single.common.as_ref(), single.detail.as_mut())?;
                self.input(single.input.as_mut())
            }
            Some(RelType::ExtensionMulti(multi)) => {
                self.extension(multi.common.as_ref(), multi.detail.as_mut())?;
                let cte = multi.detail.as_ref().map(cte_of).transpose()?.flatten();
                for (i, input) in multi.inputs.iter_mut().enumerate() {
                    let within = cte.filter(|_| i > 0);
                    self.ctes.extend(within);
                    let walked = self.relation(input);
                    within.is_some().then(|| self.ctes.pop());
                    walked?;
                }
                Ok(())
            }
            Some(RelType::ExtensionLeaf(leaf)) => self.extension(leaf.common.as_ref(), leaf.detail.as_mut()),
            Some(RelType::Reference(_)) => refused("reference"),
            Some(RelType::Write(_)) => refused("write"),
            Some(RelType::Ddl(_)) => refused("ddl"),
            Some(RelType::Update(_)) => refused("update"),
            Some(RelType::HashJoin(_)) => refused("hashJoin"),
            Some(RelType::MergeJoin(_)) => refused("mergeJoin"),
            Some(RelType::NestedLoopJoin(_)) => refused("nestedLoopJoin"),
            Some(RelType::Window(_)) => refused("window"),
            Some(RelType::Exchange(_)) => refused("exchange"),
            Some(RelType::Expand(_)) => refused("expand"),
            None => Err(Error::invalid("a relation that is none")),
        }
    }

    fn read(&mut self, read: &mut ReadRel) -> Result<(), Error> {
        self.common("read", read.common.as_ref(), read.advanced_extension.as_ref())?;
        if let Some(ReadType::NamedTable(table)) = &read.read_type {
            self.uses.tables.push(table.names.clone());
            (self.table)(read);
        }
        #[expect(deprecated)]
        match &mut read.read_type {
            Some(ReadType::NamedTable(table)) => plain("read", table.advanced_extension.as_ref())?,
            Some(ReadType::VirtualTable(table)) => {
                table.expressions.iter_mut().try_for_each(|row| self.each(&mut row.fields))?;
                for row in &mut table.values {
                    row.fields.iter_mut().try_for_each(|value| self.literal(value))?;
                }
            }
            Some(ReadType::LocalFiles(_)) => return Err(Error::refused("a localFiles relation")),
            Some(ReadType::ExtensionTable(_)) => return Err(Error::refused("an extensionTable relation")),
            Some(ReadType::IcebergTable(_)) => return Err(Error::refused("an icebergTable relation")),
            None => return Err(Error::invalid("a read names no table")),
        }
        for column in read.base_schema.iter().flat_map(|schema| &schema.r#struct).flat_map(|of| &of.types) {
            once(&mut self.uses.types, bare(column));
        }
        self.maybe(read.filter.as_deref_mut())?;
        self.maybe(read.best_effort_filter.as_deref_mut())
    }

    fn extension(&mut self, common: Option<&RelCommon>, detail: Option<&mut Any>) -> Result<(), Error> {
        let detail = detail.ok_or_else(|| Error::invalid("an extension relation says nothing"))?;
        let name = extension::name_of(detail)?.to_owned();
        self.common(&format!("crossing.{name}"), common, None)?;
        match name.as_str() {
            DistinctOn::NAME => {
                let mut distinct: DistinctOn = extension::read(detail)?;
                let before = distinct.clone();
                self.each(&mut distinct.targets)?;
                self.sorts(&mut distinct.sorts)?;
                if distinct != before {
                    *detail = distinct.any();
                }
            }
            AsOfJoin::NAME => {
                let mut join: AsOfJoin = extension::read(detail)?;
                let before = join.clone();
                self.maybe(join.expression.as_mut())?;
                if join != before {
                    *detail = join.any();
                }
            }
            Pivot::NAME => {
                let mut pivot: Pivot = extension::read(detail)?;
                let before = pivot.clone();
                self.each(&mut pivot.empty)?;
                if pivot != before {
                    *detail = pivot.any();
                }
            }
            Granted::<Expression>::NAME => {
                let mut granted: Granted<Expression> = extension::read(detail)?;
                let before = granted.clone();
                self.expression(&mut granted.condition)?;
                if granted != before {
                    *detail = granted.any();
                }
            }
            CteRef::NAME => {
                let CteRef { cte } = extension::read(detail)?;
                self.uses.open |= !self.ctes.contains(&cte);
            }
            "Slice" | "MaterializedCte" | "Series" | "PositionalJoin" | "Sample" => {}
            "Seam" => {
                return Err(Error::not_implemented("n6k-fusion serves rows a client sends only as those of a slice"));
            }
            "Write" => return Err(Error::not_implemented("n6k-fusion does not serve a Write within a relation")),
            _ => return Err(Error::not_implemented(format!("n6k-fusion does not serve crossing.{name} yet"))),
        }
        Ok(())
    }

    fn maybe(&mut self, expression: Option<&mut Expression>) -> Result<(), Error> {
        expression.map_or(Ok(()), |expression| self.expression(expression))
    }

    fn boxed(&mut self, expression: Option<&mut Box<Expression>>) -> Result<(), Error> {
        self.maybe(expression.map(|expression| &mut **expression))
    }

    fn each<'a>(&mut self, expressions: impl IntoIterator<Item = &'a mut Expression>) -> Result<(), Error> {
        expressions.into_iter().try_for_each(|expression| self.expression(expression))
    }

    fn function(&mut self, anchor: u32) -> Result<(), Error> {
        let name = self.declared.get(&anchor);
        let name = name.ok_or_else(|| Error::invalid("a call of a function the plan does not declare"))?;
        once(&mut self.uses.functions, name.clone());
        Ok(())
    }

    fn arguments(&mut self, arguments: &mut [FunctionArgument]) -> Result<(), Error> {
        for argument in arguments {
            match &mut argument.arg_type {
                Some(ArgType::Value(value)) => self.expression(value)?,
                Some(ArgType::Type(of)) => once(&mut self.uses.types, bare(of)),
                Some(ArgType::Enum(_)) | None => {}
            }
        }
        Ok(())
    }

    fn sorts(&mut self, sorts: &mut [SortField]) -> Result<(), Error> {
        for sort in sorts {
            self.maybe(sort.expr.as_mut())?;
            if let Some(SortKind::ComparisonFunctionReference(function)) = sort.sort_kind {
                self.function(function)?;
            }
        }
        Ok(())
    }

    #[expect(deprecated)]
    fn aggregate(&mut self, call: &mut AggregateFunction) -> Result<(), Error> {
        self.function(call.function_reference)?;
        self.arguments(&mut call.arguments)?;
        self.each(&mut call.args)?;
        self.sorts(&mut call.sorts)
    }

    fn subquery(&mut self, input: Option<&mut Box<Rel>>) -> Result<(), Error> {
        self.depth += 1;
        let walked = self.relation(input.ok_or_else(|| Error::invalid("a subquery without its relation"))?);
        self.depth -= 1;
        walked
    }

    #[expect(deprecated)]
    fn expression(&mut self, expression: &mut Expression) -> Result<(), Error> {
        match expression.rex_type.as_mut() {
            Some(RexType::Literal(literal)) => self.literal(literal),
            Some(RexType::Selection(selection)) => match &mut selection.root_type {
                Some(RootType::Expression(root)) => self.expression(root),
                Some(RootType::OuterReference(outer)) => {
                    self.uses.open |= usize::try_from(outer.steps_out).is_ok_and(|steps| steps > self.depth);
                    Ok(())
                }
                Some(RootType::RootReference(_)) | None => Ok(()),
                Some(RootType::LambdaParameterReference(_)) => Err(Error::refused("a lambda")),
            },
            Some(RexType::ScalarFunction(call)) => {
                call.options.iter().for_each(|option| once(&mut self.uses.options, option.name.clone()));
                self.function(call.function_reference)?;
                self.arguments(&mut call.arguments)?;
                self.each(&mut call.args)
            }
            Some(RexType::WindowFunction(call)) => {
                self.function(call.function_reference)?;
                self.arguments(&mut call.arguments)?;
                self.each(&mut call.args)?;
                self.each(&mut call.partitions)?;
                self.sorts(&mut call.sorts)
            }
            Some(RexType::IfThen(case)) => {
                for clause in &mut case.ifs {
                    self.maybe(clause.r#if.as_mut())?;
                    self.maybe(clause.then.as_mut())?;
                }
                self.boxed(case.r#else.as_mut())
            }
            Some(RexType::SwitchExpression(switch)) => self.switch(switch),
            Some(RexType::SingularOrList(list)) => {
                self.boxed(list.value.as_mut())?;
                self.each(&mut list.options)
            }
            Some(RexType::MultiOrList(list)) => {
                self.each(&mut list.value)?;
                list.options.iter_mut().try_for_each(|record| self.each(&mut record.fields))
            }
            Some(RexType::Cast(cast)) => {
                if let Some(to) = &mut cast.r#type {
                    self.name_null(to);
                    once(&mut self.uses.types, bare(to));
                }
                self.boxed(cast.input.as_mut())
            }
            Some(RexType::Subquery(subquery)) => match &mut subquery.subquery_type {
                Some(SubqueryType::Scalar(scalar)) => self.subquery(scalar.input.as_mut()),
                Some(SubqueryType::InPredicate(within)) => {
                    self.each(&mut within.needles)?;
                    self.subquery(within.haystack.as_mut())
                }
                Some(SubqueryType::SetPredicate(set)) => self.subquery(set.tuples.as_mut()),
                Some(SubqueryType::SetComparison(set)) => {
                    self.boxed(set.left.as_mut())?;
                    self.subquery(set.right.as_mut())
                }
                None => Err(Error::invalid("a subquery that is none")),
            },
            Some(RexType::Nested(nested)) => match &mut nested.nested_type {
                Some(NestedType::Struct(of)) => self.each(&mut of.fields),
                Some(NestedType::List(of)) => self.each(&mut of.values),
                Some(NestedType::Map(of)) => of.key_values.iter_mut().try_for_each(|pair| {
                    self.maybe(pair.key.as_mut())?;
                    self.maybe(pair.value.as_mut())
                }),
                None => Err(Error::invalid("a nested value that is none")),
            },
            Some(RexType::DynamicParameter(_)) => Err(Error::refused("a parameter")),
            Some(RexType::Lambda(_) | RexType::LambdaInvocation(_)) => Err(Error::refused("a lambda")),
            Some(RexType::Enum(_)) => Err(Error::refused("an enum expression")),
            None => Err(Error::invalid("an expression that is none")),
        }
    }

    fn switch(&mut self, switch: &mut SwitchExpression) -> Result<(), Error> {
        self.boxed(switch.r#match.as_mut())?;
        for clause in &mut switch.ifs {
            if let Some(value) = &mut clause.r#if {
                self.literal(value)?;
            }
            self.maybe(clause.then.as_mut())?;
        }
        self.boxed(switch.r#else.as_mut())
    }

    fn name_null(&self, of: &mut Type) {
        if let Some(Kind::UserDefined(named)) = &mut of.kind
            && named.type_parameters.is_empty()
            && Some(named.type_reference) == self.null
        {
            let name = r#type::parameter::Parameter::String("NULL".to_owned());
            named.type_parameters = vec![r#type::Parameter { parameter: Some(name) }];
        }
    }

    #[expect(deprecated)]
    fn literal(&mut self, literal: &mut Literal) -> Result<(), Error> {
        let kind = match literal.literal_type.as_mut() {
            Some(LiteralType::Boolean(_)) => Kind::Bool(r#type::Boolean::default()),
            Some(LiteralType::I8(_)) => {
                Kind::I8(r#type::I8 { type_variation_reference: varied(literal), ..Default::default() })
            }
            Some(LiteralType::I16(_)) => {
                Kind::I16(r#type::I16 { type_variation_reference: varied(literal), ..Default::default() })
            }
            Some(LiteralType::I32(_)) => {
                Kind::I32(r#type::I32 { type_variation_reference: varied(literal), ..Default::default() })
            }
            Some(LiteralType::I64(_)) => {
                Kind::I64(r#type::I64 { type_variation_reference: varied(literal), ..Default::default() })
            }
            Some(LiteralType::Fp32(_)) => Kind::Fp32(r#type::Fp32::default()),
            Some(LiteralType::Fp64(_)) => Kind::Fp64(r#type::Fp64::default()),
            Some(LiteralType::String(_) | LiteralType::FixedChar(_) | LiteralType::VarChar(_)) => {
                Kind::String(r#type::String::default())
            }
            Some(LiteralType::Binary(_) | LiteralType::FixedBinary(_)) => Kind::Binary(r#type::Binary::default()),
            Some(LiteralType::Date(_)) => Kind::Date(r#type::Date::default()),
            Some(LiteralType::Timestamp(_)) => Kind::Timestamp(r#type::Timestamp::default()),
            Some(LiteralType::TimestampTz(_)) => Kind::TimestampTz(r#type::TimestampTz::default()),
            Some(LiteralType::Time(_)) => Kind::Time(r#type::Time::default()),
            Some(LiteralType::PrecisionTime(of)) => {
                Kind::PrecisionTime(r#type::PrecisionTime { precision: of.precision, ..Default::default() })
            }
            Some(LiteralType::PrecisionTimestamp(of)) => {
                Kind::PrecisionTimestamp(r#type::PrecisionTimestamp { precision: of.precision, ..Default::default() })
            }
            Some(LiteralType::PrecisionTimestampTz(of)) => Kind::PrecisionTimestampTz(r#type::PrecisionTimestampTz {
                precision: of.precision,
                ..Default::default()
            }),
            Some(
                LiteralType::IntervalYearToMonth(_)
                | LiteralType::IntervalDayToSecond(_)
                | LiteralType::IntervalCompound(_),
            ) => Kind::IntervalCompound(r#type::IntervalCompound::default()),
            Some(LiteralType::Decimal(of)) => {
                Kind::Decimal(r#type::Decimal { precision: of.precision, scale: of.scale, ..Default::default() })
            }
            Some(LiteralType::Uuid(_)) => Kind::Uuid(r#type::Uuid::default()),
            Some(LiteralType::Null(of)) => {
                self.name_null(of);
                once(&mut self.uses.types, bare(of));
                return Ok(());
            }
            Some(LiteralType::EmptyList(of)) => Kind::List(Box::new(of.clone())),
            Some(LiteralType::EmptyMap(of)) => Kind::Map(Box::new(of.clone())),
            Some(LiteralType::List(of)) => return of.values.iter_mut().try_for_each(|value| self.literal(value)),
            Some(LiteralType::Struct(of)) => return of.fields.iter_mut().try_for_each(|value| self.literal(value)),
            Some(LiteralType::Map(of)) => {
                let pairs = of.key_values.iter_mut().flat_map(|pair| [&mut pair.key, &mut pair.value]);
                return pairs.flatten().try_for_each(|value| self.literal(value));
            }
            Some(LiteralType::UserDefined(_)) => return Err(Error::refused("a user-defined constant")),
            None => return Err(Error::invalid("a constant that is none")),
        };
        once(&mut self.uses.types, bare(&Type { kind: Some(kind) }));
        Ok(())
    }
}

fn cte_of(detail: &Any) -> Result<Option<u64>, Error> {
    if extension::name_of(detail)? != MaterializedCte::NAME {
        return Ok(None);
    }
    let MaterializedCte { cte } = extension::read(detail)?;
    Ok(Some(cte))
}

fn varied(literal: &Literal) -> u32 {
    literal.type_variation_reference
}

/// `of`, whether it may be null or not left out.
#[expect(deprecated)]
fn bare(of: &Type) -> Type {
    macro_rules! unspecified {
        ($of:expr, $($kind:ident),+) => {
            match $of.kind.as_mut() {
                $(Some(Kind::$kind(kind)) => kind.nullability = 0,)+
                _ => {}
            }
        };
    }
    let mut of = of.clone();
    unspecified!(
        of,
        Bool,
        I8,
        I16,
        I32,
        I64,
        Fp32,
        Fp64,
        String,
        Binary,
        Timestamp,
        Date,
        Time,
        IntervalYear,
        IntervalDay,
        IntervalCompound,
        TimestampTz,
        Uuid,
        FixedChar,
        Varchar,
        FixedBinary,
        Decimal,
        PrecisionTime,
        PrecisionTimestamp,
        PrecisionTimestampTz,
        Struct,
        List,
        Map,
        UserDefined
    );
    of
}

#[cfg(test)]
mod tests {
    use serde_json::{Value as Json, json};

    use super::*;
    use crate::provider::ErrorKind;

    fn plan(input: Json) -> Plan {
        serde_json::from_value(json!({
            "extensions": [
                { "extensionFunction": { "functionAnchor": 1, "name": "equal" } },
                { "extensionFunction": { "functionAnchor": 2, "name": "never_called" } },
            ],
            "relations": [{ "root": { "names": [], "input": input } }],
        }))
        .unwrap()
    }

    fn table(names: &[&str]) -> Json {
        json!({ "read": {
            "baseSchema": { "names": ["id"], "struct": { "types": [{ "i64": { "nullability": "NULLABILITY_NULLABLE" } }] } },
            "namedTable": { "names": names }
        } })
    }

    fn scalar(input: Json) -> Json {
        json!({ "subquery": { "scalar": { "input": input } } })
    }

    fn filter(input: Json, condition: Json) -> Json {
        json!({ "filter": { "input": input, "condition": condition } })
    }

    fn uses(input: Json) -> Result<Uses, Error> {
        walk(&mut plan(input), |_| {})
    }

    fn distinct(target: Json) -> Json {
        let detail = json!({ "targets": [target], "sorts": [] });
        extended("DistinctOn", detail)
    }

    fn extended(name: &str, detail: Json) -> Json {
        let bytes = Json::from(base64(detail.to_string().as_bytes()));
        json!({ "extensionSingle": {
            "input": table(&["a", "main", "t"]),
            "detail": { "typeUrl": format!("{}{name}", extension::CROSSING), "value": bytes }
        } })
    }

    fn base64(bytes: &[u8]) -> String {
        const DIGITS: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        let digits = |chunk: &[u8]| {
            let of = |i: usize| u32::from(chunk.get(i).copied().unwrap_or_default());
            let all = of(0) << 16 | of(1) << 8 | of(2);
            let digit = move |i: usize| char::from(DIGITS[(all >> (18 - 6 * i) & 63) as usize]);
            (0..4).map(move |i| if i > chunk.len() { '=' } else { digit(i) }).collect::<String>()
        };
        bytes.chunks(3).map(digits).collect()
    }

    #[test]
    fn says_what_a_plan_uses() {
        let equal = json!({ "scalarFunction": { "functionReference": 1, "arguments": [
            { "value": { "selection": { "directReference": { "structField": { "field": 0 } }, "rootReference": {} } } },
            { "value": { "cast": { "type": { "string": {} }, "input": { "literal": { "i64": "1" } } } } },
        ] } });
        let found = uses(filter(table(&["main", "t"]), equal)).unwrap();
        assert_eq!(found.tables, [["main", "t"]]);
        assert_eq!(found.relations, ["filter", "read"]);
        assert_eq!(found.functions, ["equal"]);
        assert_eq!(found.types.len(), 2);
    }

    #[test]
    fn tables_of_subqueries_are_seen_and_renamed_wherever_they_are() {
        let within = || scalar(table(&["b", "main", "u"]));
        for input in [
            filter(table(&["a", "main", "t"]), within()),
            filter(table(&["a", "main", "t"]), json!({ "singularOrList": { "value": within(), "options": [] } })),
            json!({ "project": { "input": table(&["a", "main", "t"]), "expressions": [
                { "ifThen": { "ifs": [], "else": { "cast": { "type": { "string": {} }, "input": within() } } } }
            ] } }),
            distinct(within()),
            extended("Granted", json!({ "condition": within() })),
        ] {
            let mut plan = plan(input.clone());
            let found = walk(&mut plan, |read| drop(names(read).remove(0))).unwrap();
            assert_eq!(found.tables.len(), 2, "{input}");
            assert!(found.tables.contains(&["b", "main", "u"].map(str::to_owned).to_vec()), "{input}");
            let renamed = walk(&mut plan, |_| {}).unwrap();
            assert!(renamed.tables.iter().all(|names| names.len() == 2), "{input}: {:?}", renamed.tables);
        }
    }

    #[test]
    fn a_plan_with_nothing_to_rename_is_as_it_was() {
        let mut given = plan(distinct(scalar(table(&["b", "main", "u"]))));
        let before = given.clone();
        walk(&mut given, |_| {}).unwrap();
        assert_eq!(given, before);
    }

    #[test]
    fn what_is_not_known_is_refused() {
        let kind = |input: Json| uses(input.clone()).map(drop).expect_err(&input.to_string()).kind;
        assert_eq!(kind(json!({ "hashJoin": {} })), ErrorKind::Permission);
        assert_eq!(kind(json!({ "read": { "localFiles": { "items": [] } } })), ErrorKind::Permission);
        assert_eq!(kind(extended("Teleport", json!({}))), ErrorKind::NotImplemented);
        assert_eq!(kind(extended("Seam", json!({}))), ErrorKind::NotImplemented);
        assert_eq!(kind(json!({ "extensionLeaf": { "detail": { "typeUrl": "other.Slice" } } })), ErrorKind::Permission);
        assert_eq!(kind(json!({})), ErrorKind::Invalid);
        let undeclared = json!({ "scalarFunction": { "functionReference": 7 } });
        assert_eq!(kind(filter(table(&["main", "t"]), undeclared)), ErrorKind::Invalid);
        let parameter = json!({ "dynamicParameter": {} });
        assert_eq!(kind(filter(table(&["main", "t"]), parameter)), ErrorKind::Permission);
        let enhanced = json!({ "filter": {
            "input": table(&["main", "t"]), "advancedExtension": { "enhancement": { "typeUrl": "x" } }
        } });
        assert_eq!(kind(enhanced), ErrorKind::NotImplemented);
    }

    #[test]
    fn what_a_write_uses_is_seen_and_it_reaches_no_table() {
        let declared = plan(table(&["main", "t"])).extensions;
        let equal =
            |value: Json| json!({ "scalarFunction": { "functionReference": 1, "arguments": [{ "value": value }] } });
        let write = |value: Json| -> Write {
            serde_json::from_value(json!({ "table": "t", "actions": [
                { "when": "WHEN_MATCHED", "type": "MERGE_UPDATE", "columns": ["a"], "values": [equal(value)] }
            ] }))
            .unwrap()
        };
        let found = walk_write(&mut write(json!({ "literal": { "i64": "1" } })), &declared).unwrap();
        assert_eq!((found.functions, found.types.len()), (vec!["equal".to_owned()], 1));
        let refused = walk_write(&mut write(scalar(table(&["main", "u"]))), &declared).unwrap_err();
        assert_eq!(refused.kind, ErrorKind::Permission);
    }

    #[test]
    fn a_null_is_named_and_no_other_type_is() {
        let mut given: Plan = serde_json::from_value(json!({
            "extensions": [
                { "extensionType": { "typeAnchor": 1, "name": "fp16" } },
                { "extensionType": { "typeAnchor": 2, "name": "null" } },
            ],
            "relations": [{ "root": { "names": [], "input": { "project": {
                "input": table(&["main", "t"]),
                "expressions": [
                    { "literal": { "null": { "userDefined": { "typeReference": 1 } } } },
                    { "literal": { "null": { "userDefined": { "typeReference": 2 } } } },
                    { "cast": {
                        "type": { "userDefined": { "typeReference": 2 } }, "input": { "literal": { "i64": "1" } }
                    } },
                ],
            } } } }],
        }))
        .unwrap();
        let types = walk(&mut given, |_| {}).unwrap().types;
        let names = types.iter().filter_map(|of| match &of.kind {
            Some(Kind::UserDefined(of)) => Some((of.type_reference, of.type_parameters.len())),
            _ => None,
        });
        assert_eq!(names.collect::<Vec<_>>(), [(1, 0), (2, 1)]);
    }
}
