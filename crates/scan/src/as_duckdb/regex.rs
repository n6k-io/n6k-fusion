//! RE2's regular expressions, which are DuckDB's, as those of the `regex` crate, which reads some of them otherwise.

const CLASSES: [&str; 14] = [
    "alnum", "alpha", "ascii", "blank", "cntrl", "digit", "graph", "lower", "print", "punct", "space", "upper", "word",
    "xdigit",
];
/// The most times RE2 repeats.
const MOST: u32 = 1_000;

/// What `\code` is, of ASCII alone, if it is a class.
fn class(code: char) -> Option<&'static str> {
    Some(match code {
        'd' => "[0-9]",
        'D' => "[^0-9]",
        's' => "[\\t\\n\\f\\r ]",
        'S' => "[^\\t\\n\\f\\r ]",
        'w' => "[0-9A-Za-z_]",
        'W' => "[^0-9A-Za-z_]",
        _ => return None,
    })
}

pub fn translated(regex: &str) -> Result<String, String> {
    let wrong = |what: &str| Err(format!("the regular expression {regex:?} {what}"));
    let mut made = String::with_capacity(regex.len());
    let mut rest = regex;
    // Whether it is within `[]`.
    let mut is_within = false;
    while let Some(next) = rest.chars().next() {
        let after = &rest[next.len_utf8()..];
        match next {
            '\\' => {
                let Some(code) = after.chars().next() else { return wrong("ends in \\") };
                rest = &after[code.len_utf8()..];
                match (code, class(code)) {
                    (_, Some(class)) if is_within => made.push_str(class),
                    (_, Some(class)) => made.extend(["(?-i:", class, ")"]),
                    ('b' | 'B', _) if !is_within => made.extend(["(?-u:\\", if code == 'b' { "b" } else { "B" }, ")"]),
                    ('Q', _) if !is_within => {
                        let (quoted, left) = rest.split_once("\\E").unwrap_or((rest, ""));
                        quoted.chars().for_each(|of| push_literal(&mut made, of));
                        rest = left;
                    }
                    ('<' | '>', _) => made.push(code),
                    _ => made.extend(['\\', code]),
                }
                continue;
            }
            '[' if !is_within => {
                is_within = true;
                made.push('[');
                rest = after;
                if let Some(left) = rest.strip_prefix('^') {
                    made.push('^');
                    rest = left;
                }
                // The first is one of the class, not its end.
                if let Some(left) = rest.strip_prefix(']') {
                    made.push_str("\\]");
                    rest = left;
                }
                continue;
            }
            '[' if after.starts_with(':') => {
                let Some((name, left)) = after[1..].split_once(":]") else { return wrong("has a [: without its :]") };
                if !CLASSES.contains(&name.trim_start_matches('^')) {
                    return wrong(&format!("names no class: [:{name}:]"));
                }
                made.extend(["[:", name, ":]"]);
                rest = left;
                continue;
            }
            '[' | '&' | '~' if is_within => made.extend(['\\', next]),
            '-' if is_within && after.starts_with('-') => {
                if after.starts_with("-]") {
                    return wrong("ends a class in --");
                }
                made.push_str("\\--");
                rest = &after[1..];
                continue;
            }
            ']' => {
                made.push_str(if is_within { "]" } else { "\\]" });
                is_within = false;
            }
            '{' if !is_within => match repeats(after) {
                Some(most) if most > MOST => return wrong(&format!("repeats more than {MOST} times")),
                Some(_) => made.push('{'),
                None => made.push_str("\\{"),
            },
            '(' if !is_within => {
                let flags = after.strip_prefix('?').and_then(|after| after.split([':', ')', '<', 'P']).next());
                if flags.is_some_and(|flags| flags.contains(|flag| !"imsU-".contains(flag))) {
                    return wrong("has a group RE2 does not know");
                }
                made.push('(');
            }
            _ => made.push(next),
        }
        rest = after;
    }
    Ok(made)
}

fn push_literal(made: &mut String, of: char) {
    if of.is_ascii_punctuation() {
        made.push('\\');
    }
    made.push(of);
}

/// The most times what follows a `{` says, if it is a repetition.
fn repeats(after: &str) -> Option<u32> {
    let (said, _) = after.split_once('}')?;
    let (from, to) = said.split_once(',').unwrap_or((said, said));
    let is_number = |of: &str| !of.is_empty() && of.bytes().all(|of| of.is_ascii_digit());
    if !is_number(from) || !(to.is_empty() || is_number(to)) {
        return None;
    }
    let number = |of: &str| if of.is_empty() { 0 } else { of.parse().unwrap_or(u32::MAX) };
    Some(number(from).max(number(to)))
}
