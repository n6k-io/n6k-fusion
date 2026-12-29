//! What a client is told of changes to what is served.

use super::*;

/// The names of the databases a connection has open, by `ns`.
pub(super) type Attached = Arc<Mutex<BTreeMap<i64, String>>>;

pub(super) struct Watching {
    pub attached: Attached,
    pub context: Context,
    pub outbound: Outbound,
    /// Told of every database that is for it, open or not.
    pub attached_invalidations: bool,
}

impl Watcher for Watching {
    fn context(&self) -> &Context {
        &self.context
    }

    fn catalogs_changed(&self, names: &[String]) {
        let push = vec![("t", FT_PUSH.into()), ("op", OP_CATALOGS_CHANGED.into()), ("catalogs", strings(names))];
        let _ = self.outbound.send(encode(push, &[]));
    }

    fn invalidated(&self, name: &str, schemas: &[String], is_for_it: &dyn Fn() -> bool) {
        let push = |ns: Option<i64>| {
            let mut push = vec![("t", FT_PUSH.into()), ("op", OP_CATALOG_INVALIDATED.into())];
            push.extend(ns.map(|ns| ("ns", ns.into())));
            push.push(("schemas", strings(schemas)));
            push
        };
        let attached = self.attached.lock().expect("attached lock poisoned");
        for (ns, _) in attached.iter().filter(|(_, open)| *open == name) {
            let _ = self.outbound.send(encode(push(Some(*ns)), &[]));
        }
        if self.attached_invalidations && is_for_it() {
            let lowest = attached.keys().next().copied();
            let _ = self.outbound.send(encode([push(lowest), vec![("catalog", name.into())]].concat(), &[]));
        }
    }
}
