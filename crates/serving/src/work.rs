//! A plan's work, whoever made it: what is settled before it runs, and what a provider is given of it.

use std::sync::Arc;

use n6k_fusion_common::wire::plan::{self, From, Work, Written};
use n6k_fusion_core::{Core, Lent};
use n6k_fusion_protocol::limits::DatabaseLimits;
use n6k_fusion_protocol::provider::{Change, Error, Provider as _, Rows, Source};

use crate::error::LinkError;
use crate::event::Facts;

/// The memory a plan takes once read, for each byte of its text: an empty list is two, and a value of 32 or more.
pub const PLAN_BYTES: usize = 32;

/// Names the tables of a statement's `work` in full, of `catalog` where it does not say, and notes them in `facts`, those
/// it writes first. `gone` are the catalogs that cannot be used, and why. Gives the limits of the databases it is on.
pub fn prepare<'a>(
    work: impl IntoIterator<Item = &'a mut Work>,
    lent: &[&Lent],
    core: &Core,
    catalog: Option<&str>,
    gone: &[(String, String)],
    facts: &Facts,
) -> Result<Vec<Arc<DatabaseLimits>>, LinkError> {
    let tables = core.tables();
    let (mut names, mut read) = (Vec::new(), Vec::new());
    let mut verbs = Vec::new();
    for work in work {
        read.extend(plan::in_full(work, catalog, &tables)?);
        if let Work::Write(written) = work {
            let write = &written.write;
            names.push(vec![write.catalog.clone().unwrap_or_default(), write.schema.clone(), write.table.clone()]);
            verbs.push(write.verb());
        }
    }
    read.retain(|names| !lent.iter().any(|lent| lent.is(names)));
    names.extend(read);
    let mut named: Vec<String> = Vec::new();
    for name in names.iter().map(|names| names.join(".")) {
        if !named.contains(&name) {
            named.push(name);
        }
    }
    let _ = facts.tables.set(named);
    verbs.dedup();
    let _ = facts.verb.set(match verbs[..] {
        [] => "select",
        [verb] => verb,
        _ => "merge",
    });
    let why = |names: &Vec<String>| gone.iter().find(|(name, _)| names.first() == Some(name));
    match names.iter().find_map(why) {
        Some((_, why)) => Err(LinkError::invalid_input(why.clone())),
        None => Ok(core.limits_of(names.iter().filter_map(|names| names.first()).map(String::as_str))),
    }
}

/// The one slice of a plan that no client sends rows for.
pub fn whole(plan: &str) -> Result<Work, LinkError> {
    let mut slices = plan::parse(plan)?;
    let (Some(mut slice), true) = (slices.pop(), slices.is_empty()) else {
        return Err(LinkError::not_implemented("n6k-fusion runs a plan of one relation here, and no other"));
    };
    slice.take_seam(|_| Err(unsent()))?;
    match &slice.work {
        Work::Write(written) if matches!(written.source, Some(From::Seam(_))) => Err(unsent().into()),
        _ => Ok(slice.work),
    }
}

fn unsent() -> Error {
    Error::invalid("the plan waits for rows that nothing sends: its client has them")
}

/// `sent` are the rows of its `Seam`, if it is of one. `continues` and `more` are as in `Change`.
pub fn change(written: Written, sent: Option<Rows>, continues: bool, more: bool) -> Result<Change, LinkError> {
    let Written { write, declared, source } = written;
    let source = match (source, sent) {
        (None, _) => None,
        (Some(From::Relation(relation)), _) => Some(Source::Plan(relation)),
        (Some(From::Seam(_)), Some(rows)) => Some(Source::Rows(rows)),
        (Some(From::Seam(_)), None) => return Err(unsent().into()),
    };
    Ok(Change { write, declared, source, continues, more })
}
