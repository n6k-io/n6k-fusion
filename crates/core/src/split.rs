//! Cuts a plan into what each provider runs, and what is left to run over their rows.

use std::collections::HashMap;
use std::sync::Arc;

use n6k_fusion_common::types::{Column, Columns, Type, of_substrait, to_substrait};
use n6k_fusion_common::typing;
use n6k_fusion_protocol::extension::RUN_HERE;
use n6k_fusion_protocol::plan::{self, Uses, names};
use n6k_fusion_protocol::provider::{Declared, Error, Provider, ROW_ID, Supported, Supports, Table};
use n6k_fusion_protocol::substrait::proto::expression::RexType;
use n6k_fusion_protocol::substrait::proto::expression::ScalarFunction;
use n6k_fusion_protocol::substrait::proto::extensions::simple_extension_declaration::MappingType;
use n6k_fusion_protocol::substrait::proto::fetch_rel::CountMode;
use n6k_fusion_protocol::substrait::proto::function_argument::ArgType;
use n6k_fusion_protocol::substrait::proto::read_rel::{NamedTable, ReadType};
use n6k_fusion_protocol::substrait::proto::rel::RelType;
use n6k_fusion_protocol::substrait::proto::{
    Expression, FetchRel, FilterRel, FunctionArgument, NamedStruct, ReadRel, Rel, r#type,
};

use crate::Core;

/// The schema, in what is left of a plan, of what its parts give.
pub const PARTS: &str = "n6k parts";

/// What one provider runs.
pub struct Part {
    pub provider: String,
    /// Its tables are named in full.
    pub relation: Rel,
    pub columns: Columns,
    /// As `schema.table`.
    pub tables: Vec<String>,
}

/// A table in full, as a plan names it.
pub type Named = Vec<String>;

pub struct Splitter<'a> {
    pub of: &'a Core,
    pub declared: &'a [Declared],
    /// What each provider of the plan said of all it uses, by its name.
    pub answers: HashMap<String, Answers>,
    /// By provider.
    pub tables: HashMap<String, Arc<[Table]>>,
    /// One that was cut into others is gone.
    pub parts: Vec<Option<Part>>,
}

/// Takes the catalog off the name `read` has of its table.
pub fn unqualify(read: &mut ReadRel) {
    let names = names(read);
    if names.len() == 3 {
        names.remove(0);
    }
}

pub fn said(tables: &[Named]) -> Vec<String> {
    let mut said: Vec<String> = Vec::new();
    for names in tables {
        let table = names[1..].join(".");
        if !said.contains(&table) {
            said.push(table);
        }
    }
    said
}

fn asked(uses: &Uses) -> Result<Supports, Error> {
    let types = uses.types.iter().map(|of| of_substrait(of).map(|of| of.to_string()));
    let types = types.collect::<Result<_, _>>().map_err(|e| Error::not_implemented(e.to_string()))?;
    Ok(Supports { relations: uses.relations.clone(), functions: uses.functions.clone(), types })
}

/// What a provider said of all that a plan uses.
pub struct Answers {
    asked: Supports,
    said: Supported,
}

impl Answers {
    pub async fn of(provider: &dyn Provider, uses: &Uses) -> Result<Self, Error> {
        let asked = asked(uses)?;
        let said = provider.supports(&asked).await;
        Ok(Self { asked, said })
    }

    /// Of what runs here.
    pub fn here(uses: &Uses) -> Result<Self, Error> {
        let asked = asked(uses)?;
        let mut said = n6k_fusion_scan::supports(&asked);
        // Which no provider is sent.
        for (name, has) in asked.relations.iter().zip(&mut said.relations) {
            *has |= name.strip_prefix("crossing.").is_some_and(|name| RUN_HERE.contains(&name));
        }
        Ok(Self { asked, said })
    }

    /// The first of what `uses`, a part of that plan, tells of that is not supported, as `the function sqrt`.
    pub fn missing(&self, uses: &Uses) -> Result<Option<String>, Error> {
        let of = asked(uses)?;
        for (what, wanted, asked, said) in [
            ("relation", &of.relations, &self.asked.relations, &self.said.relations),
            ("function", &of.functions, &self.asked.functions, &self.said.functions),
            ("type", &of.types, &self.asked.types, &self.said.types),
        ] {
            // One without an answer is not supported.
            let has = |name: &String| asked.iter().zip(said).any(|(asked, yes)| asked == name && *yes);
            if let Some(missing) = wanted.iter().find(|name| !has(name)) {
                return Ok(Some(format!("the {what} {missing}")));
            }
        }
        Ok(None)
    }
}

/// An error for the first of what a plan `uses` that `provider` does not support.
pub async fn check(name: &str, provider: &dyn Provider, uses: &Uses) -> Result<(), Error> {
    not_missing(name, Answers::of(provider, uses).await?.missing(uses)?)
}

fn not_missing(name: &str, missing: Option<String>) -> Result<(), Error> {
    match missing {
        Some(missing) => Err(Error::not_implemented(format!("{name} does not serve {missing}"))),
        None => Ok(()),
    }
}

/// The name of the table `rel` reads, if it is only that.
pub fn read_of(rel: &Rel) -> Option<&Named> {
    let Some(RelType::Read(read)) = &rel.rel_type else { return None };
    match &read.read_type {
        Some(ReadType::NamedTable(table)) => Some(&table.names),
        _ => None,
    }
}

pub fn schema_of(columns: &Columns) -> NamedStruct {
    // One that is not read as it is, is held as text.
    let types = columns.iter().map(|column| to_substrait(&column.data_type));
    let r#struct = r#type::Struct { types: types.collect(), ..Default::default() };
    NamedStruct { names: columns.iter().map(|column| column.name.clone()).collect(), r#struct: Some(r#struct) }
}

pub fn read(names: Named, columns: &Columns) -> Rel {
    let table = NamedTable { names, advanced_extension: None };
    let read = ReadRel {
        base_schema: Some(schema_of(columns)),
        read_type: Some(ReadType::NamedTable(table)),
        ..ReadRel::default()
    };
    Rel { rel_type: Some(RelType::Read(Box::new(read))) }
}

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

impl Splitter<'_> {
    /// `rel` with the largest parts of it that a provider runs in place of them. What that uses is told.
    pub fn split(&mut self, rel: &mut Rel, whole_too: bool) -> Result<Uses, Error> {
        self.split_knowing(rel, whole_too, None)
    }

    /// `runs`: where `rel` is a filter that is not to be tried whole, which of its conditions its provider runs.
    fn split_knowing(&mut self, rel: &mut Rel, whole_too: bool, runs: Option<&[bool]>) -> Result<Uses, Error> {
        let declared = self.declared;
        let mut first = !whole_too;
        plan::cut(rel, declared, &mut |rel| {
            if std::mem::take(&mut first) {
                self.divide(rel, runs)?;
                return Ok(true);
            }
            self.hand_over(rel)
        })
    }

    /// Cuts part `at`, which its provider turned out not to run, into smaller ones; `None` where it is as small as can
    /// be. `runs`: which of its `trials` its provider ran.
    pub fn split_part(&mut self, at: usize, rel: &mut Rel, runs: Option<&[bool]>) -> Result<bool, Error> {
        let Some(part) = self.parts[at].take_if(|part| read_of(&part.relation).is_none()) else {
            return Ok(false);
        };
        let mut relation = Some(part.relation);
        self.split_knowing(relation.as_mut().expect("just put there"), false, runs)?;
        let id = at.to_string();
        plan::cut(rel, self.declared, &mut |rel| match read_of(rel) {
            Some(names) if matches!(&names[..], [schema, name] if schema == PARTS && *name == id) => {
                if let Some(relation) = relation.take() {
                    *rel = relation;
                }
                Ok(false)
            }
            _ => Ok(true),
        })?;
        Ok(true)
    }

    /// Whether to look below `rel`: it is not a provider's.
    fn hand_over(&mut self, rel: &mut Rel) -> Result<bool, Error> {
        let uses = plan::walk_relation(rel, self.declared, |_| {})?;
        if uses.tables.is_empty() {
            return Ok(true);
        }
        let read = read_of(rel).cloned();
        match self.part(rel, uses) {
            Ok(part) => {
                *rel = self::read(vec![PARTS.to_owned(), self.parts.len().to_string()], &part.columns);
                self.parts.push(Some(part));
                Ok(false)
            }
            Err(why) if read.is_some() => Err(why),
            Err(_) => {
                self.divide(rel, None)?;
                Ok(true)
            }
        }
    }

    /// The conditions of `rel`, each over its input alone and giving no rows, if it is a filter of several.
    pub fn trials(&self, rel: &Rel) -> Vec<Rel> {
        let Some(RelType::Filter(filter)) = &rel.rel_type else { return Vec::new() };
        let conditions = filter.condition.as_deref().and_then(|condition| self.conjunction(condition));
        let trial = |condition| {
            let filter = FilterRel { condition: Some(Box::new(condition)), ..(**filter).clone() };
            let filter = Rel { rel_type: Some(RelType::Filter(Box::new(filter))) };
            #[expect(deprecated)]
            let none = Some(CountMode::Count(0));
            let fetch = FetchRel { input: Some(Box::new(filter)), count_mode: none, ..FetchRel::default() };
            Rel { rel_type: Some(RelType::Fetch(Box::new(fetch))) }
        };
        conditions.map(|(_, all)| all.into_iter().map(trial).collect()).unwrap_or_default()
    }

    fn missing(&self, name: &str, uses: &Uses) -> Result<Option<String>, Error> {
        let answers = self.answers.get(name);
        answers.ok_or_else(|| Error::not_implemented(format!("{name} was not asked")))?.missing(uses)
    }

    /// The one provider of `tables`.
    fn sole(&self, tables: &[Named]) -> Result<(String, Arc<dyn Provider>), Error> {
        let several = || Error::not_implemented("it is of several databases");
        let name = &tables.first().ok_or_else(several)?[0];
        if tables.iter().any(|names| names[0] != *name) {
            return Err(several());
        }
        let provider = self.of.named(name).ok_or_else(|| Error::refused(format!("the table {:?}", tables[0])))?;
        Ok((name.clone(), provider))
    }

    fn part(&mut self, rel: &Rel, uses: Uses) -> Result<Part, Error> {
        let (name, provider) = self.sole(&uses.tables)?;
        if uses.open {
            return Err(Error::not_implemented("it reads what is outside it"));
        }
        not_missing(&name, self.missing(&name, &uses)?)?;
        let tables = self.tables.entry(name.clone()).or_insert_with(|| provider.tables().into());
        let table = |schema: &str, name: &str| {
            let table = tables.iter().find(|table| table.schema == schema && table.name == name);
            let table = table.ok_or_else(|| Error::refused(format!("the table {:?}", [schema, name])))?;
            Ok(columns_of(table).iter().map(typing::Column::served).collect())
        };
        let mut own = rel.clone();
        plan::walk_relation(&mut own, self.declared, unqualify)?;
        let given = typing::Reader::new(self.declared, &table).relation(&own)?.columns;
        let columns = given.into_iter().enumerate().map(|(i, column)| Column {
            unsupported: column.unread.map(|unread| unread.error),
            ..Column::new(format!("c{i}"), column.of, true)
        });
        Ok(Part {
            provider: name,
            relation: rel.clone(),
            columns: Columns::new(columns.collect()),
            tables: said(&uses.tables),
        })
    }

    /// Puts those parts of a filter that its input's provider runs below the others: of those it supports, the ones that
    /// `runs` says it does.
    fn divide(&self, rel: &mut Rel, runs: Option<&[bool]>) -> Result<(), Error> {
        let Some(RelType::Filter(filter)) = &mut rel.rel_type else { return Ok(()) };
        let (Some(input), Some(condition)) = (&mut filter.input, &filter.condition) else { return Ok(()) };
        let of_input = plan::walk_relation(input, self.declared, |_| {})?;
        let Ok((name, _)) = self.sole(&of_input.tables) else { return Ok(()) };
        let Some((and, mut parts)) = self.conjunction(condition) else { return Ok(()) };
        let mut below = Vec::new();
        let mut above = Vec::new();
        for (at, mut part) in parts.drain(..).enumerate() {
            let uses = plan::walk_expression(&mut part, self.declared)?;
            let is_run = runs.is_none_or(|runs| runs.get(at) == Some(&true))
                && uses.tables.is_empty()
                && !uses.open
                && self.missing(&name, &uses).is_ok_and(|missing| missing.is_none());
            if is_run { below.push(part) } else { above.push(part) }
        }
        if below.is_empty() || above.is_empty() {
            return Ok(());
        }
        let below = FilterRel {
            input: Some(input.clone()),
            condition: Some(Box::new(conjoined(and, below))),
            ..FilterRel::default()
        };
        **input = Rel { rel_type: Some(RelType::Filter(Box::new(below))) };
        filter.condition = Some(Box::new(conjoined(and, above)));
        Ok(())
    }

    /// The parts of `a AND b`, and what its plan declares `AND` as.
    fn conjunction(&self, condition: &Expression) -> Option<(u32, Vec<Expression>)> {
        let Some(RexType::ScalarFunction(call)) = &condition.rex_type else { return None };
        let is_and = self.declared.iter().any(|declared| match &declared.mapping_type {
            Some(MappingType::ExtensionFunction(function)) => {
                function.function_anchor == call.function_reference && typing::options::bare(&function.name) == "and"
            }
            _ => false,
        });
        if !is_and {
            return None;
        }
        let mut parts = Vec::new();
        for argument in &call.arguments {
            let Some(ArgType::Value(value)) = &argument.arg_type else { return None };
            match self.conjunction(value) {
                Some((_, more)) => parts.extend(more),
                None => parts.push(value.clone()),
            }
        }
        Some((call.function_reference, parts))
    }
}

fn conjoined(and: u32, mut parts: Vec<Expression>) -> Expression {
    if parts.len() == 1 {
        return parts.remove(0);
    }
    let argument = |value| FunctionArgument { arg_type: Some(ArgType::Value(value)) };
    let call = ScalarFunction {
        function_reference: and,
        arguments: parts.into_iter().map(argument).collect(),
        output_type: Some(to_substrait(&Type::Boolean)),
        ..ScalarFunction::default()
    };
    Expression { rex_type: Some(RexType::ScalarFunction(call)) }
}
