//! A type is said in its own files: the rest of the code asks it what it needs, and so stays the same as types are
//! added. Each shared file may name only the types listed for it here.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

/// What each shared file says of a type itself, and why.
const NAMED: &[(&str, &[&str])] = &[
    // A number written as a float is taken for the decimal it says, beside a whole number or a decimal.
    ("scan/src/align.rs", &["Decimal", "Int", "Text"]),
    // Which calls the server runs, by the types of their arguments.
    ("common/src/functions.rs", &["Boolean", "Date", "Float", "Int", "Text"]),
    ("common/src/typing/align.rs", &["Decimal", "Float", "Int", "Null", "Text"]),
    // What a condition, a count and a LIKE are.
    ("common/src/typing/read.rs", &["Boolean", "Float", "Int", "Null", "Text"]),
    // A client says most constants by their text.
    ("common/src/typing/constant.rs", &["Text", "Uuid"]),
    // A whole number is cast to the nearest double, and anything to text.
    ("common/src/typing/fails.rs", &["Float", "Int", "Text"]),
    // A row's id is a number.
    ("sql/src/lib.rs", &["Int"]),
    // A row's id is a number, and a condition a boolean.
    ("core/src/split.rs", &["Boolean", "Int"]),
    // A table's row id is a BIGINT.
    ("provider/narrowed/src/condition.rs", &["Int"]),
    // What a call answers may be of any type.
    ("sql/src/relation.rs", &["Null"]),
    // Which calls a database runs, by the types of their arguments.
    ("sql/src/signatures.rs", &["Decimal", "Null"]),
    // A column its database reads the type of itself is written as its text.
    ("sql/src/write.rs", &["Text"]),
    // A Postgres client is sent each labelled value as text.
    ("cli/src/pg.rs", &["Text"]),
    // The rows a write answers with have a text column of what it did.
    ("provider/n6k/src/write.rs", &["Text"]),
    // A remote's double may not hold all a numeric's digits.
    ("provider/n6k/src/lib.rs", &["Float"]),
    // A remote counts in 64 bits, and casts numbers to doubles and text as this server does.
    ("provider/n6k/src/plan.rs", &["Float", "Int", "Text"]),
    // Any value read from a file is held exactly as text or bytes.
    ("provider/files/src/table.rs", &["Binary", "Text"]),
    // A cast to text is Postgres's own; and which calls it computes as fusion does, by the types of their arguments.
    ("provider/postgres/src/sql.rs", &["Date", "Float", "Int", "Text", "TimestampTz"]),
    // How Databricks is to read a constant of each type, and which casts and calls it makes as fusion does.
    ("provider/databricks/src/sql.rs", &["Binary", "Boolean", "Date", "Float", "Int", "Text"]),
    // How MySQL is to read a constant of each type, and which casts and calls it makes as fusion does.
    (
        "provider/mysql/src/sql.rs",
        &["Binary", "Boolean", "Date", "Decimal", "Float", "Int", "Text", "Timestamp", "TimestampTz"],
    ),
    // A write answers whether each row keeps to its grants; a value DuckDB's appender misreads is sent as text.
    ("provider/duckdb/src/write.rs", &["Boolean", "Text"]),
    // Which calls DuckDB computes as fusion does, by the types of their arguments.
    ("provider/duckdb/src/sql.rs", &["Date", "Decimal", "Float", "Int", "Text"]),
    // Postgres is sent a list column as its elements, and the rows they are of.
    ("provider/postgres/src/write.rs", &["List"]),
    // Python's `list[...]` names a list type.
    ("provider/python/src/schema.rs", &["List"]),
    // numpy's days are dates.
    ("provider/python/src/column.rs", &["Date"]),
];

fn crates() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("..")
}

fn sources(under: &Path, found: &mut Vec<PathBuf>) {
    for entry in fs::read_dir(under).unwrap().flatten() {
        let path = entry.path();
        let name = entry.file_name().to_string_lossy().into_owned();
        if path.is_dir() {
            if !["types", "tests", "target"].contains(&name.as_str()) {
                sources(&path, found);
            }
        } else if name.ends_with(".rs") && name != "types.rs" {
            found.push(path);
        }
    }
}

/// Each `Type::Name` in `text`, outside its tests.
fn named(text: &str) -> BTreeSet<String> {
    let text = text.split("#[cfg(test)]").next().unwrap_or(text);
    let mut found = BTreeSet::new();
    for (at, _) in text.match_indices("Type::") {
        let before = text[..at].chars().next_back();
        if before.is_some_and(|c| c.is_alphanumeric() || c == '_') {
            continue;
        }
        let name: String = text[at + 6..].chars().take_while(|c| c.is_alphanumeric()).collect();
        if name.starts_with(char::is_uppercase) {
            found.insert(name);
        }
    }
    found
}

#[test]
fn shared_files_name_only_the_types_they_must() {
    let root = crates().canonicalize().unwrap();
    let mut files = Vec::new();
    sources(&root, &mut files);
    let allowed: BTreeMap<&str, &[&str]> = NAMED.iter().copied().collect();
    let mut wrong = Vec::new();
    for file in files {
        let relative = file.strip_prefix(&root).unwrap().to_string_lossy().replace('\\', "/");
        if relative.starts_with("testing/") {
            continue;
        }
        let may = allowed.get(relative.as_str()).copied().unwrap_or_default();
        for name in named(&fs::read_to_string(&file).unwrap()) {
            if !may.contains(&name.as_str()) {
                wrong.push(format!("{relative} names Type::{name}"));
            }
        }
    }
    assert!(wrong.is_empty(), "say these in the type's own files:\n{}", wrong.join("\n"));
}

/// A field made from an Arrow type alone does not say a labelled type.
#[test]
fn shared_files_take_types_from_fields() {
    let root = crates().canonicalize().unwrap();
    let mut files = Vec::new();
    sources(&root, &mut files);
    let mut wrong = Vec::new();
    for file in files {
        let relative = file.strip_prefix(&root).unwrap().to_string_lossy().replace('\\', "/");
        let text = fs::read_to_string(&file).unwrap();
        let text = text.split("#[cfg(test)]").next().unwrap_or(&text);
        if text.contains("try_from(&Field::new(") {
            wrong.push(relative);
        }
    }
    assert!(wrong.is_empty(), "take the type from the values' own field:\n{}", wrong.join("\n"));
}
