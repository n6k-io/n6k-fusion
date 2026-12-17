use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use serde_yaml_ng::Value;

pub type Lookup<'a> = &'a dyn Fn(&str) -> Option<String>;

const ENCODED: &AsciiSet = &NON_ALPHANUMERIC.remove(b'-').remove(b'.').remove(b'_').remove(b'~');

/// `value` with each `${NAME}` in its strings replaced.
pub fn filled(at: &str, value: Value, lookup: Lookup<'_>) -> Result<Value, String> {
    Ok(match value {
        Value::String(text) => Value::String(fill(&text, lookup).map_err(|e| format!("{at}: {e}"))?),
        Value::Sequence(items) => {
            Value::Sequence(items.into_iter().map(|item| filled(at, item, lookup)).collect::<Result<_, _>>()?)
        }
        Value::Mapping(map) => {
            let entries = map.into_iter().map(|(key, value)| {
                let at = key.as_str().map_or_else(|| at.to_owned(), |key| format!("{at}.{key}"));
                Ok::<_, String>((key, filled(&at, value, lookup)?))
            });
            Value::Mapping(entries.collect::<Result<_, _>>()?)
        }
        other => other,
    })
}

/// `$${` is a `${` as it is. What goes into a URL is percent-encoded, unless it is all of it.
fn fill(text: &str, lookup: Lookup<'_>) -> Result<String, String> {
    let in_url = text.contains("://");
    let mut out = String::new();
    let mut rest = text;
    while let Some(start) = rest.find("${") {
        if rest[..start].ends_with('$') {
            out.push_str(&rest[..start - 1]);
            out.push_str("${");
            rest = &rest[start + 2..];
            continue;
        }
        out.push_str(&rest[..start]);
        let (name, after) = rest[start + 2..].split_once('}').ok_or("a ${ has no }")?;
        if name.is_empty() || !name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
            return Err("${…} must hold the name of an environment variable".to_owned());
        }
        let value = lookup(name).ok_or_else(|| format!("the environment variable {name} is not set"))?;
        if in_url {
            out.extend(utf8_percent_encode(&value, ENCODED));
        } else {
            out.push_str(&value);
        }
        rest = after;
    }
    out.push_str(rest);
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn with(text: &str) -> Result<String, String> {
        fill(text, &|name| match name {
            "PW" => Some("p@ss:/w %rd".to_owned()),
            "URL" => Some("postgres://u:p%40@h/d".to_owned()),
            "NESTED" => Some("${PW}".to_owned()),
            _ => None,
        })
    }

    #[test]
    fn fills() {
        assert_eq!(with("${PW}").unwrap(), "p@ss:/w %rd");
        assert_eq!(with("a-${PW}-b").unwrap(), "a-p@ss:/w %rd-b");
        assert_eq!(with("postgres://u:${PW}@h/d").unwrap(), "postgres://u:p%40ss%3A%2Fw%20%25rd@h/d");
        assert_eq!(with("${URL}").unwrap(), "postgres://u:p%40@h/d");
        assert_eq!(with("${NESTED}").unwrap(), "${PW}");
        assert_eq!(with("$${PW} $5 ${PW}").unwrap(), "${PW} $5 p@ss:/w %rd");
    }

    #[test]
    fn refuses() {
        assert_eq!(with("x${GONE}").unwrap_err(), "the environment variable GONE is not set");
        assert!(with("${PW").is_err());
        assert!(with("${}").is_err());
        assert!(with("${PW:-x}").is_err());
    }

    #[test]
    fn says_where() {
        let value = serde_yaml_ng::from_str("postgres: { password: '${GONE}' }").unwrap();
        let error = filled("mydb", value, &|_| None).unwrap_err();
        assert_eq!(error, "mydb.postgres.password: the environment variable GONE is not set");
    }
}
