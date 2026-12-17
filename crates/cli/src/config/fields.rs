use serde_yaml_ng::{Mapping, Value};

/// A YAML mapping, each key of which is taken once. Its errors name keys, and never a value: one may be a secret.
pub struct Fields {
    at: String,
    map: Mapping,
}

impl Fields {
    pub fn new(at: impl Into<String>, value: Value) -> Result<Self, String> {
        let at = at.into();
        match value {
            Value::Mapping(map) => Ok(Self { at, map }),
            _ => Err(format!("{at} must be a mapping")),
        }
    }

    pub fn parse(text: &str) -> Result<Self, String> {
        match serde_yaml_ng::from_str(text).map_err(|e| e.to_string())? {
            Value::Mapping(map) => Ok(Self { at: String::new(), map }),
            _ => Err("it must be a mapping".to_owned()),
        }
    }

    pub fn at(&self, key: &str) -> String {
        if self.at.is_empty() { key.to_owned() } else { format!("{}.{key}", self.at) }
    }

    pub fn take(&mut self, key: &str) -> Option<Value> {
        self.map.remove(key).filter(|value| !value.is_null())
    }

    pub fn text(&mut self, key: &str) -> Result<Option<String>, String> {
        match self.take(key) {
            None => Ok(None),
            Some(Value::String(text)) => Ok(Some(text)),
            Some(_) => Err(format!("{} must be a string, in quotes if it looks like something else", self.at(key))),
        }
    }

    pub fn required(&mut self, key: &str) -> Result<String, String> {
        self.text(key)?.filter(|text| !text.is_empty()).ok_or_else(|| format!("{} is missing", self.at(key)))
    }

    pub fn rest(self) -> Result<Vec<(String, Value)>, String> {
        let Self { at, map } = self;
        let named = map.into_iter().map(|(key, value)| match key {
            Value::String(key) => Ok((key, value)),
            _ if at.is_empty() => Err("a name must be a string".to_owned()),
            _ => Err(format!("{at}: a name must be a string")),
        });
        named.collect()
    }

    pub fn finish(self, known: &str) -> Result<(), String> {
        let at = self.at.clone();
        match self.rest()?.first() {
            Some((key, _)) if at.is_empty() => Err(format!("{key:?} is not one of {known}")),
            Some((key, _)) => Err(format!("{at}: {key:?} is not one of {known}")),
            None => Ok(()),
        }
    }
}
