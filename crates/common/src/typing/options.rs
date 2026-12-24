//! The options a call states, which say how engines that differ are to read it.

use n6k_fusion_protocol::extension::COMPAT_ESCAPE as ESCAPE;
use n6k_fusion_protocol::provider::Error;
use n6k_fusion_protocol::substrait::proto::expression::ScalarFunction;

const LIKES: [&str; 4] = ["like", "not_like", "ilike", "not_ilike"];

const COMPARISONS: [&str; 8] =
    ["equal", "not_equal", "lt", "lte", "gt", "gte", "is_distinct_from", "is_not_distinct_from"];

/// `name` without the argument types a compound one has (`like:str_str`).
pub fn bare(name: &str) -> &str {
    name.split_once(':').map_or(name, |(bare, _)| bare)
}

/// The escape character `call` states, of the function `name`. A LIKE has none otherwise.
pub fn escape_of(name: &str, call: &ScalarFunction) -> Result<Option<char>, Error> {
    let name = bare(name);
    let mut escape = None;
    for option in call.options.iter().filter(|option| option.name == ESCAPE) {
        if !LIKES.contains(&name) {
            return Err(Error::invalid(format!("{name} takes no option {:?}", option.name)));
        }
        let mut chars = match &option.preference[..] {
            [one] => one.chars(),
            _ => return Err(Error::invalid("compat_escape holds one value")),
        };
        escape = match (chars.next(), chars.next()) {
            (Some(one), None) => Some(one),
            _ => return Err(Error::invalid("compat_escape is one character")),
        };
    }
    Ok(escape)
}

/// An error for an option of `call`, of the function `name`, that is not done as it asks. Of `compat_json_compare`, how a
/// comparison of JSON reads it, only by its text is done: DuckDB's reading.
pub fn check_options(name: &str, call: &ScalarFunction) -> Result<(), Error> {
    let function = bare(name);
    for option in call.options.iter().filter(|o| o.name.starts_with("compat_") && o.name != ESCAPE) {
        let (option, preference) = (&option.name, &option.preference);
        if option != "compat_json_compare" || !COMPARISONS.contains(&function) {
            return Err(Error::invalid(format!("{function} takes no option {option:?}")));
        }
        if !matches!(&preference[..], [only] if only == "text") {
            let preference = preference.join(", ");
            return Err(Error::not_implemented(format!("n6k-fusion does not do {option} {preference}")));
        }
    }
    Ok(())
}

/// `pattern`, with no escape character but `escape`, as one where `\` is.
pub fn backslashed(pattern: &str, escape: Option<char>) -> Result<String, Error> {
    let mut written = String::with_capacity(pattern.len());
    let mut chars = pattern.chars();
    while let Some(c) = chars.next() {
        if Some(c) == escape {
            let escaped = chars.next();
            let escaped = escaped.ok_or_else(|| Error::invalid("a LIKE pattern ends in its escape character"))?;
            written.push('\\');
            written.push(escaped);
        } else if c == '\\' {
            written.push_str("\\\\");
        } else {
            written.push(c);
        }
    }
    Ok(written)
}

#[cfg(test)]
mod tests {
    use n6k_fusion_protocol::substrait::proto::FunctionOption;

    use super::*;

    fn with(options: &[(&str, &[&str])]) -> ScalarFunction {
        let options = options.iter().map(|(name, preference)| FunctionOption {
            name: (*name).to_owned(),
            preference: preference.iter().map(|p| (*p).to_owned()).collect(),
        });
        ScalarFunction { options: options.collect(), ..ScalarFunction::default() }
    }

    #[test]
    fn escape_is_stated_on_a_like_only() {
        assert_eq!(escape_of("like:str_str", &with(&[])).unwrap(), None);
        assert_eq!(escape_of("ilike", &with(&[("compat_escape", &["!"])])).unwrap(), Some('!'));
        assert_eq!(escape_of("like", &with(&[("case_sensitivity", &["CASE_SENSITIVE"])])).unwrap(), None);
        for (name, options) in [
            ("upper", &[("compat_escape", &["!"][..])][..]),
            ("like", &[("compat_escape", &["!!"])]),
            ("like", &[("compat_escape", &[])]),
            ("like", &[("compat_escape", &["!", "#"])]),
        ] {
            assert!(escape_of(name, &with(options)).is_err(), "{name} {options:?}");
        }
    }

    #[test]
    fn patterns_are_written_for_a_backslash() {
        for (pattern, escape, written) in [
            ("a%_", None, "a%_"),
            ("%\\%", None, "%\\\\%"),
            ("C:\\temp", None, "C:\\\\temp"),
            ("a!%b", Some('!'), "a\\%b"),
            ("a!!b\\", Some('!'), "a\\!b\\\\"),
            ("a\\%", Some('\\'), "a\\%"),
        ] {
            assert_eq!(backslashed(pattern, escape).unwrap(), written, "{pattern} {escape:?}");
        }
        assert!(backslashed("a!", Some('!')).is_err());
        assert!(backslashed("a\\", Some('\\')).is_err());
    }
}
