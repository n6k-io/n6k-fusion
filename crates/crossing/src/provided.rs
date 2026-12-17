//! What servers serve of a provider: its database, seen through its views and grants, then each server's own grants, then
//! whatever serves that again. A change is worked out for all of them before any is changed.

use std::collections::{BTreeMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard, Weak};

use n6k_fusion_core::database::{Database, DatabaseError, Problems};
use n6k_fusion_core::grants::{Governed, GrantSpec};
use n6k_fusion_core::view::Viewed;

use crate::served::{Served, ServedDatabase};

/// `(schema, name, SQL)`
pub type View = (String, String, String);

/// What is not served as a name: `(schema.name, why, whether clients still see it, and are told so)`.
pub type ProblemsByServedName = Vec<(String, Vec<(String, String, bool)>)>;

const VERBS: [&str; 5] = ["select", "insert", "update", "delete", "call"];

type Governing = (Arc<dyn Database>, Problems);

/// `before`: what it replaces.
fn governed(database: &Arc<dyn Database>, specs: Vec<GrantSpec>, before: Option<&Arc<dyn Database>>) -> Governing {
    let (governed, problems) = Governed::of_those_that_fit(database, specs, before.map(|before| &**before));
    (Arc::new(governed), problems)
}

/// An error, if one of `problems` is of `added`.
fn fits(problems: &Problems, added: Option<&str>) -> Result<(), String> {
    match problems.iter().find(|(of, _)| Some(of.as_str()) == added) {
        Some((of, why)) => Err(format!("{of}: {why}")),
        None => Ok(()),
    }
}

/// `Provided`, as one server serves it under one name.
struct Serving {
    server: Weak<Served>,
    name: String,
    /// What the server gave for it when it was added, which no other has.
    entry: Arc<ServedDatabase>,
    /// The server's own.
    grants: Option<Vec<GrantSpec>>,
    governed: Arc<dyn Database>,
}

impl Serving {
    fn is(&self, server: &Arc<Served>, name: &str) -> bool {
        std::ptr::eq(self.server.as_ptr(), Arc::as_ptr(server)) && self.name == name
    }

    fn govern(&self, database: &Arc<dyn Database>) -> Governing {
        match &self.grants {
            None => (Arc::clone(database), Problems::new()),
            Some(grants) => governed(database, grants.clone(), Some(&self.governed)),
        }
    }
}

#[derive(Default)]
struct Provision {
    /// What it serves again; `None` for a provider's own database.
    again: Option<Arc<ServedDatabase>>,
    views: Vec<View>,
    grants: Vec<GrantSpec>,
    /// All it has is granted, but for what `grants` names.
    passes: bool,
    /// While it is served.
    database: Option<Arc<dyn Database>>,
    /// That, as `govern` last gave it.
    governed: Option<Arc<dyn Database>>,
    servings: Vec<Serving>,
}

impl Provision {
    /// `database` with its views, under its grants, whatever servers grant of it.
    fn govern(&self, database: &Arc<dyn Database>) -> Result<Governing, String> {
        let (viewed, unfit) = self.viewed(database)?;
        if self.passes && self.grants.is_empty() {
            return Ok((viewed, unfit));
        }
        let all = VERBS.iter().filter(|_| self.passes).map(|verb| GrantSpec::everything(verb, None));
        let specs = all.chain(self.grants.iter().cloned()).collect();
        let (governed, mut problems) = governed(&viewed, specs, self.governed.as_ref());
        // That there is no such table to grant says less than why the view is not there.
        problems.retain(|(of, _)| !unfit.iter().any(|(view, _)| view == of));
        problems.extend(unfit);
        Ok((governed, problems))
    }

    fn viewed(&self, database: &Arc<dyn Database>) -> Result<Governing, String> {
        if self.views.is_empty() {
            return Ok((Arc::clone(database), Problems::new()));
        }
        let viewed = Viewed::of_those_that_fit(database, self.views.clone());
        let (viewed, unfit) = viewed.map_err(|e| e.strip_backtrace())?;
        Ok((Arc::new(viewed), unfit))
    }

    fn prune_dead_servings(&mut self) {
        self.servings.retain(|serving| serving.server.strong_count() > 0);
        if self.servings.is_empty() {
            (self.database, self.governed) = (None, None);
        }
    }
}

/// What a server is to serve in place of what it does.
struct Change {
    of: u64,
    server: Arc<Served>,
    name: String,
    database: Arc<dyn Database>,
    /// Under the provider's grants, and then the server's too.
    own: Arc<dyn Database>,
    governed: Arc<dyn Database>,
    problems: Problems,
}

/// A provider, and what is served again of it, however many servers on.
#[derive(Default)]
struct Family {
    provisions: BTreeMap<u64, Provision>,
    next: u64,
    /// Why none of it can be served.
    failure: Option<String>,
}

impl Family {
    fn provision(&mut self, of: u64) -> &mut Provision {
        self.provisions.get_mut(&of).expect("there for as long as its `Provided`")
    }

    fn provision_served_from(&self, entry: &Arc<ServedDatabase>) -> Option<u64> {
        let of = |p: &Provision| p.again.as_ref().is_some_and(|again| Arc::ptr_eq(again, entry));
        self.provisions.iter().find(|(_, provision)| of(provision)).map(|(id, _)| *id)
    }

    /// What serving `database` as `of` changes, wherever that is served. An error, if a grant there does not fit `added`.
    fn changes(
        &self,
        of: u64,
        database: &Arc<dyn Database>,
        added: Option<&str>,
        changes: &mut Vec<Change>,
    ) -> Result<(), String> {
        let provision = &self.provisions[&of];
        let (own, misfits) = provision.govern(database)?;
        fits(&misfits, added)?;
        for serving in &provision.servings {
            let Some(server) = serving.server.upgrade() else {
                continue;
            };
            let name = serving.name.clone();
            let (governed, mut problems) = serving.govern(&own);
            fits(&problems, added).map_err(|why| format!("{name}: {why}"))?;
            problems.extend(misfits.iter().cloned());
            let again = self.provision_served_from(&serving.entry);
            let database = Arc::clone(database);
            let (own, now) = (Arc::clone(&own), Arc::clone(&governed));
            changes.push(Change { of, server, name, database, own, governed: now, problems });
            if let Some(again) = again {
                self.changes(again, &governed, added, changes)?;
            }
        }
        Ok(())
    }

    fn apply(&mut self, changes: Vec<Change>) -> ProblemsByServedName {
        let mut unserved = ProblemsByServedName::new();
        for Change { of, server, name, database, own, governed, problems } in changes {
            let provision = self.provision(of);
            (provision.database, provision.governed) = (Some(database), Some(own));
            let broken = governed.unservable();
            let is_broken = |of: &str| broken.iter().any(|b| format!("{}.{}", b.schema, b.name) == of);
            let problems = problems.into_iter().map(|(of, why)| (is_broken(&of), of, why));
            let problems = problems.map(|(is_broken, of, why)| (of, why, is_broken)).collect();
            if let Some(serving) = provision.servings.iter_mut().find(|serving| serving.is(&server, &name)) {
                serving.governed = Arc::clone(&governed);
                let _ = server.replace(&name, governed);
            }
            unserved.push((name, problems));
        }
        unserved
    }

    fn replace(
        &mut self,
        of: u64,
        database: &Arc<dyn Database>,
        added: Option<&str>,
    ) -> Result<ProblemsByServedName, String> {
        let mut changes = Vec::new();
        self.changes(of, database, added, &mut changes)?;
        Ok(self.apply(changes))
    }

    fn fail(&self, of: u64, why: &str) {
        for serving in &self.provisions[&of].servings {
            if let Some(server) = serving.server.upgrade() {
                let _ = server.fail(&serving.name, format!("{}: {why}", serving.name));
            }
            if let Some(again) = self.provision_served_from(&serving.entry) {
                self.fail(again, why);
            }
        }
    }

    fn remove(
        &mut self,
        of: u64,
        server: &Arc<Served>,
        name: &str,
        removed: &mut Vec<(u64, String)>,
    ) -> Result<(), DatabaseError> {
        let provision = self.provision(of);
        let at = provision.servings.iter().position(|serving| serving.is(server, name));
        let serving = at.map(|at| provision.servings.remove(at));
        provision.prune_dead_servings();
        if let Some(again) = serving.and_then(|serving| self.provision_served_from(&serving.entry)) {
            let servings = &self.provision(again).servings;
            let servings: Vec<_> = servings.iter().map(|s| (s.server.upgrade(), s.name.clone())).collect();
            for (server, name) in servings {
                if let Some(server) = server {
                    self.remove(again, &server, &name, removed)?;
                }
            }
        }
        server.remove(name)?;
        removed.push((server.id, name.to_owned()));
        Ok(())
    }
}

/// What servers are given of a provider, or of what another server serves.
pub struct Provided {
    family: Arc<Mutex<Family>>,
    id: u64,
}

impl Drop for Provided {
    fn drop(&mut self) {
        self.family().provisions.remove(&self.id);
    }
}

impl Provided {
    /// `passes`: all a provider has is granted, but for what `grants` names.
    pub fn new(grants: Vec<GrantSpec>, passes: bool) -> Self {
        Self::within(Arc::default(), Provision { grants, passes, ..Provision::default() })
    }

    /// What a server serves of this as `entry`, for other servers to serve.
    pub fn served_from(&self, entry: &Arc<ServedDatabase>) -> Self {
        let again = Some(Arc::clone(entry));
        Self::within(Arc::clone(&self.family), Provision { again, passes: true, ..Provision::default() })
    }

    fn within(family: Arc<Mutex<Family>>, provision: Provision) -> Self {
        let id = {
            let mut family = family.lock().expect("family lock poisoned");
            family.next += 1;
            let id = family.next;
            family.provisions.insert(id, provision);
            id
        };
        Self { family, id }
    }

    fn family(&self) -> MutexGuard<'_, Family> {
        self.family.lock().expect("family lock poisoned")
    }

    /// Its database, while a server serves it.
    pub fn database(&self) -> Option<Arc<dyn Database>> {
        let mut family = self.family();
        let provision = family.provision(self.id);
        provision.prune_dead_servings();
        provision.database.clone()
    }

    /// Of one made by `served_from`: what that server serves; `None` once it does not.
    pub fn source(&self) -> Option<Arc<dyn Database>> {
        let family = self.family();
        let entry = family.provisions[&self.id].again.as_ref()?;
        let mut servings = family.provisions.values().flat_map(|provision| &provision.servings);
        servings.find(|serving| Arc::ptr_eq(&serving.entry, entry)).map(|serving| Arc::clone(&serving.governed))
    }

    /// `database` with the views of this, but those that do not fit it.
    pub fn viewed(&self, database: &Arc<dyn Database>) -> Result<(Arc<dyn Database>, Problems), String> {
        self.family().provisions[&self.id].viewed(database)
    }

    pub fn failure(&self) -> Option<String> {
        self.family().failure.clone()
    }

    /// Opens `entry`, which `server` lists as `name`, with `database`, under `grants` too. `false` if it has been removed.
    pub fn serve(
        &self,
        server: &Arc<Served>,
        name: &str,
        entry: &Arc<ServedDatabase>,
        database: Arc<dyn Database>,
        grants: Option<Vec<GrantSpec>>,
    ) -> Result<bool, String> {
        let mut family = self.family();
        let provision = family.provision(self.id);
        let of = |problems: Problems| match problems.into_iter().next() {
            Some((of, why)) => Err(format!("{name}: {of}: {why}")),
            None => Ok(()),
        };
        let refused = Governed::refused(&*provision.viewed(&database)?.0, &provision.grants);
        let (own, problems) = provision.govern(&database)?;
        of(problems)?;
        of(refused)?;
        of(Governed::refused(&*own, grants.as_deref().unwrap_or_default()))?;
        let ungoverned = Arc::clone(&own);
        let (name, entry, governed) = (name.to_owned(), Arc::clone(entry), own);
        let mut serving = Serving { server: Arc::downgrade(server), name, entry, grants, governed };
        let (governed, problems) = serving.govern(&serving.governed);
        of(problems)?;
        serving.governed = Arc::clone(&governed);
        if !server.finish_opening(&serving.name, &serving.entry, governed) {
            return Ok(false);
        }
        provision.servings.push(serving);
        (provision.database, provision.governed) = (Some(database), Some(ungoverned));
        Ok(true)
    }

    /// Stops `server` serving this as `name`, and whatever serves that again. The server and name of each.
    pub fn remove(&self, server: &Arc<Served>, name: &str) -> Result<Vec<(u64, String)>, DatabaseError> {
        let mut removed = Vec::new();
        self.family().remove(self.id, server, name, &mut removed)?;
        Ok(removed)
    }

    /// Refuses every client's statements on it, until it is replaced.
    pub fn fail(&self, why: String) {
        let mut family = self.family();
        family.fail(self.id, &why);
        family.failure = Some(why);
    }

    /// Serves `database` wherever this is served.
    pub fn replace(&self, database: &Arc<dyn Database>) -> Result<ProblemsByServedName, String> {
        let mut family = self.family();
        let before: Vec<_> = family.provisions[&self.id].servings.iter().map(|s| s.governed.tables()).collect();
        let mut unserved = family.replace(self.id, database, None)?;
        family.failure = None;
        for (serving, before) in family.provisions[&self.id].servings.iter().zip(before) {
            let gone = before.iter().filter(|t| serving.governed.table(&t.schema, &t.name).is_none());
            let gone = gone.map(|t| format!("{}.{}", t.schema, t.name));
            let Some((_, problems)) = unserved.iter_mut().find(|(name, _)| *name == serving.name) else {
                continue;
            };
            for of in gone {
                if !problems.iter().any(|(named, ..)| *named == of) {
                    problems.push((of, "it is gone".to_owned(), false));
                }
            }
        }
        Ok(unserved)
    }

    /// Makes `change`, and serves `database`, if there is one, as it then is. On an error nothing has changed.
    fn change_or_restore(
        &self,
        change: impl FnOnce(&mut Provision),
        database: Option<&Arc<dyn Database>>,
        added: Option<&str>,
        check: impl FnOnce(&Problems) -> Result<(), String>,
    ) -> Result<ProblemsByServedName, String> {
        let mut family = self.family();
        let provision = family.provision(self.id);
        let before = (provision.views.clone(), provision.grants.clone(), provision.passes);
        change(provision);
        let Some(database) = database else {
            return Ok(ProblemsByServedName::new());
        };
        let checked = provision.govern(database).and_then(|(_, problems)| check(&problems));
        let done = checked.and_then(|()| family.replace(self.id, database, added));
        if done.is_err() {
            let provision = family.provision(self.id);
            (provision.views, provision.grants, provision.passes) = before;
        }
        done
    }

    /// Replaces all its grants. An error if one does not fit what it names; a server's own that no longer fit are given.
    pub fn set_grants(
        &self,
        grants: Vec<GrantSpec>,
        database: Option<&Arc<dyn Database>>,
    ) -> Result<ProblemsByServedName, String> {
        let name =
            |spec: &GrantSpec| spec.on.as_ref().map_or("*".to_owned(), |(schema, name)| format!("{schema}.{name}"));
        // What fits no longer for another reason must not keep the owner from taking a grant back.
        let named: HashSet<String> = grants.iter().map(name).collect();
        let check = |problems: &Problems| match problems.iter().find(|(of, _)| named.contains(of)) {
            Some((of, why)) => Err(format!("{of}: {why}")),
            None => Ok(()),
        };
        if let Some(database) = database {
            let viewed = self.viewed(database)?.0;
            if let Some((of, why)) = Governed::refused(&*viewed, &grants).into_iter().next() {
                return Err(format!("{of}: {why}"));
            }
        }
        self.change_or_restore(
            |provision| (provision.grants, provision.passes) = (grants, false),
            database,
            None,
            check,
        )
    }

    /// With `grants` too, those of `added`, which `database` now has.
    pub fn add_grants(
        &self,
        grants: Vec<GrantSpec>,
        database: Option<&Arc<dyn Database>>,
        added: &str,
    ) -> Result<(), String> {
        self.change_or_restore(|provision| provision.grants.extend(grants), database, Some(added), |_| Ok(())).map(drop)
    }

    /// Serves `database`, where a table is replaced or removed, with `grants` in place of the table's; without, it keeps
    /// those it has. An error if one does not fit `replaced`. `is_rpc_too`: what is granted of the RPC of its name stays.
    pub fn replace_table(
        &self,
        table: (&str, &str),
        grants: Option<Vec<GrantSpec>>,
        is_rpc_too: bool,
        database: Option<&Arc<dyn Database>>,
        replaced: Option<&str>,
    ) -> Result<ProblemsByServedName, String> {
        let change = |provision: &mut Provision| {
            let Some(grants) = grants else {
                return;
            };
            provision.grants.retain_mut(|spec| {
                if !spec.on.as_ref().is_some_and(|(schema, name)| (schema.as_str(), name.as_str()) == table) {
                    return true;
                }
                spec.verbs.retain(|verb| verb.verb == "call");
                // One of nothing keeps a grant of everything from the RPC.
                is_rpc_too
            });
            provision.grants.extend(grants);
        };
        self.change_or_restore(change, database, replaced, |_| Ok(()))
    }

    /// Without `grants`, one of everything is for it, or it is not served until `set_grants` names it.
    pub fn add_view(
        &self,
        view: View,
        grants: Option<Vec<GrantSpec>>,
        database: Option<&Arc<dyn Database>>,
    ) -> Result<(), String> {
        let added = format!("{}.{}", view.0, view.1);
        let is_there = |(schema, name, _): &View| (schema, name) == (&view.0, &view.1);
        if self.family().provisions[&self.id].views.iter().any(is_there) {
            return Err(format!("{added} is already a view"));
        }
        let change = |provision: &mut Provision| {
            // That all else passes is of what there is already.
            let nothing = provision.passes.then(|| vec![GrantSpec::nothing(&view.0, &view.1)]);
            provision.grants.extend(grants.or(nothing).unwrap_or_default());
            provision.views.push(view);
        };
        self.change_or_restore(change, database, Some(&added), |_| Ok(())).map(drop)
    }

    /// Replaces the grants `server` has of its own for this as `name`. An error if one does not fit; what serves it again
    /// and no longer fits is given.
    pub fn set_grants_of(
        &self,
        server: &Arc<Served>,
        name: &str,
        grants: Vec<GrantSpec>,
    ) -> Result<ProblemsByServedName, String> {
        let mut family = self.family();
        let provision = family.provision(self.id);
        let at = provision.servings.iter().position(|serving| serving.is(server, name));
        let (Some(at), Some(database)) = (at, &provision.database) else {
            return Err(DatabaseError::NotServed(name.to_owned()).to_string());
        };
        let own = provision.govern(database)?.0;
        let refused = Governed::refused(&*own, &grants);
        let (governed, problems) = governed(&own, grants.clone(), Some(&provision.servings[at].governed));
        if let Some((of, why)) = problems.into_iter().chain(refused).next() {
            return Err(format!("{name}: {of}: {why}"));
        }
        let entry = Arc::clone(&provision.servings[at].entry);
        let mut changes = Vec::new();
        if let Some(again) = family.provision_served_from(&entry) {
            family.changes(again, &governed, None, &mut changes)?;
        }
        server.replace(name, Arc::clone(&governed)).map_err(|e| e.to_string())?;
        let serving = &mut family.provision(self.id).servings[at];
        (serving.grants, serving.governed) = (Some(grants), governed);
        Ok(family.apply(changes))
    }
}
