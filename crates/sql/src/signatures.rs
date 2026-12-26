//! The functions of its own that a database may be called on, as a list of them says: a line for each of a function's
//! overloads, `name(TYPE, TYPE)`, or `aggregate name(TYPE)` for one over rows. A type followed by `...` is of each
//! argument from there on, `DECIMAL` is of any size, and `ANY` is every type. A line `-name` is of one that is known, and
//! not to be called; what follows `#` is for people.

use std::collections::{BTreeSet, HashMap};

use n6k_fusion_common::types::Type;

#[derive(Clone, Debug, PartialEq)]
enum Takes {
    Of(Type),
    Decimal,
    Any,
}

impl Takes {
    fn read(name: &str) -> Option<Self> {
        match name {
            "ANY" => Some(Self::Any),
            "DECIMAL" => Some(Self::Decimal),
            _ => name.parse().ok().filter(|of| *of != Type::Null).map(Self::Of),
        }
    }

    fn takes(&self, given: &Type) -> bool {
        match self {
            Self::Any => true,
            Self::Decimal => matches!(given, Type::Decimal(_)),
            Self::Of(of) => *given != Type::Null && given.widens_to(of),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
struct Overload {
    args: Vec<Takes>,
    more: Option<Takes>,
}

impl Overload {
    fn read(args: &str) -> Option<Self> {
        let (mut own, mut more) = (Vec::new(), None);
        for arg in args.split(", ").filter(|arg| !arg.is_empty()) {
            match arg.strip_suffix("...") {
                Some(each) => more = Some(Takes::read(each)?),
                None => own.push(Takes::read(arg)?),
            }
        }
        Some(Self { args: own, more })
    }

    fn takes(&self, given: &[Type]) -> bool {
        if given.len() < self.args.len() {
            return false;
        }
        let (own, rest) = given.split_at(self.args.len());
        own.iter().zip(&self.args).all(|(given, takes)| takes.takes(given))
            && rest.iter().all(|given| self.more.as_ref().is_some_and(|more| more.takes(given)))
    }
}

pub struct Signatures {
    /// By name, and whether it is over rows.
    overloads: HashMap<(String, bool), Vec<Overload>>,
    refused: BTreeSet<String>,
}

fn overload(signature: &str) -> Option<((String, bool), Overload)> {
    let (signature, over_rows) = match signature.strip_prefix("aggregate ") {
        Some(signature) => (signature, true),
        None => (signature, false),
    };
    let (name, args) = signature.strip_suffix(')')?.split_once('(')?;
    Some(((name.to_owned(), over_rows), Overload::read(args)?))
}

impl Signatures {
    /// # Panics
    /// On a line that is none.
    pub fn read(list: &str) -> Self {
        let (mut overloads, mut refused) = (HashMap::<_, Vec<_>>::new(), BTreeSet::new());
        for line in list.lines().map(|line| line.split('#').next().unwrap_or_default().trim()) {
            if let Some(name) = line.strip_prefix('-') {
                refused.insert(name.to_owned());
            } else if !line.is_empty() {
                let (of, one) = overload(line).unwrap_or_else(|| panic!("{line:?} is no signature"));
                overloads.entry(of).or_default().push(one);
            }
        }
        Self { overloads, refused }
    }

    pub fn has(&self, name: &str) -> bool {
        [false, true].into_iter().any(|over_rows| self.overloads.contains_key(&(name.to_owned(), over_rows)))
    }

    pub fn takes(&self, name: &str, types: &[Type], over_rows: bool) -> bool {
        let overloads = self.overloads.get(&(name.to_owned(), over_rows));
        overloads.is_some_and(|overloads| overloads.iter().any(|overload| overload.takes(types)))
    }

    /// Whether `signature`, as a line has it, is of types fusion has and none of the lines takes them.
    pub fn lacks(&self, signature: &str) -> bool {
        let Some((of, wanted)) = overload(signature) else { return false };
        let is_within = |own: &Takes, wider: &Takes| match (own, wider) {
            (_, Takes::Any) | (Takes::Decimal, Takes::Decimal) => true,
            (Takes::Of(own), wider) => wider.takes(own),
            _ => false,
        };
        let covers = |line: &Overload| {
            let last = line.more.as_ref();
            wanted.args.len() >= line.args.len()
                && wanted
                    .args
                    .iter()
                    .enumerate()
                    .all(|(at, own)| line.args.get(at).or(last).is_some_and(|wider| is_within(own, wider)))
                && wanted.more.as_ref().is_none_or(|own| last.is_some_and(|wider| is_within(own, wider)))
        };
        !self.overloads.get(&of).is_some_and(|lines| lines.iter().any(covers))
    }

    /// The names of those known, and not to be called.
    pub fn refused(&self) -> impl Iterator<Item = &str> {
        self.refused.iter().map(String::as_str)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn takes_what_its_types_widen_to() {
        let own = Signatures::read(
            "# Of dates\ndate_trunc(VARCHAR, TIMESTAMP)\nsqrt(DOUBLE)\nround(DECIMAL, INTEGER)\npi()\n\
             concat(ANY, ANY...)\naggregate median(DOUBLE)\n-getenv # tells of the server\n",
        );
        let takes = |name: &str, types: &[&str], over_rows| {
            own.takes(name, &types.iter().map(|of| of.parse().unwrap()).collect::<Vec<_>>(), over_rows)
        };
        assert!(takes("date_trunc", &["VARCHAR", "TIMESTAMP"], false));
        assert!(!takes("date_trunc", &["VARCHAR", "VARCHAR"], false));
        assert!(!takes("date_trunc", &["VARCHAR"], false));
        assert!(takes("sqrt", &["INTEGER"], false) && !takes("sqrt", &["VARCHAR"], false));
        assert!(!takes("sqrt", &["NULL"], false));
        assert!(takes("round", &["DECIMAL(9,2)", "INTEGER"], false));
        assert!(takes("pi", &[], false) && !takes("pi", &["DOUBLE"], false));
        assert!(takes("concat", &["VARCHAR", "DATE", "BOOLEAN"], false) && !takes("concat", &[], false));
        assert!(takes("median", &["DOUBLE"], true) && !takes("median", &["DOUBLE"], false));
        assert!(!own.has("getenv") && own.refused().eq(["getenv"]));
        assert!(own.lacks("sqrt(VARCHAR)") && !own.lacks("sqrt(FLOAT)") && !own.lacks("sqrt(NOT_A_TYPE)"));
    }
}
