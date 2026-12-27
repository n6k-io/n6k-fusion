use rmpv::Value;

pub const PROTOCOL_VERSION: i64 = 13;
pub const MAX_CONCURRENT_REQS: i64 = 64;
pub const DEFAULT_BATCH_CREDITS: i64 = 8;
/// How often a client that waits to be authenticated is told to go on waiting.
pub const PENDING_INTERVAL_MS: u64 = 2000;
/// How long a socket may say nothing before its hello.
pub const HELLO_TIMEOUT_MS: u64 = 5000;
/// Open at once on a socket, as n6k's own server has it.
pub const MAX_LINKS: usize = 64;

pub const FT_REQ: i64 = 1;
pub const FT_RESP_SCHEMA: i64 = 2;
pub const FT_RESP_CHUNK: i64 = 3;
pub const FT_RESP_END: i64 = 4;
pub const FT_ERR: i64 = 5;
pub const FT_CANCEL: i64 = 6;
pub const FT_CREDIT: i64 = 7;
pub const FT_PUSH: i64 = 8;
pub const FT_PING: i64 = 9;
pub const FT_PONG: i64 = 10;
pub const FT_HELLO: i64 = 11;
pub const FT_HELLO_ACK: i64 = 12;
pub const FT_HELLO_ERR: i64 = 13;
pub const FT_OPEN: i64 = 15;
pub const FT_OPEN_ACK: i64 = 16;
pub const FT_OPEN_ERR: i64 = 17;
pub const FT_OPEN_PENDING: i64 = 18;
pub const FT_HELLO_PENDING: i64 = 19;
pub const FT_LINK_OPEN: i64 = 20;
pub const FT_LINK_CANCEL: i64 = 21;
pub const FT_LINK_CLOSE: i64 = 22;
pub const FT_LINK_END: i64 = 23;
pub const FT_STREAM_DATA: i64 = 24;
pub const FT_STREAM_END: i64 = 25;
pub const FT_STREAM_CREDIT: i64 = 26;

pub const FRAME_TYPES: &[(&str, i64)] = &[
    ("REQ", FT_REQ),
    ("RESP_SCHEMA", FT_RESP_SCHEMA),
    ("RESP_CHUNK", FT_RESP_CHUNK),
    ("RESP_END", FT_RESP_END),
    ("ERR", FT_ERR),
    ("CANCEL", FT_CANCEL),
    ("CREDIT", FT_CREDIT),
    ("PUSH", FT_PUSH),
    ("PING", FT_PING),
    ("PONG", FT_PONG),
    ("HELLO", FT_HELLO),
    ("HELLO_ACK", FT_HELLO_ACK),
    ("HELLO_ERR", FT_HELLO_ERR),
    ("OPEN", FT_OPEN),
    ("OPEN_ACK", FT_OPEN_ACK),
    ("OPEN_ERR", FT_OPEN_ERR),
    ("HELLO_PENDING", FT_HELLO_PENDING),
    ("LINK_OPEN", FT_LINK_OPEN),
    ("LINK_CANCEL", FT_LINK_CANCEL),
    ("LINK_CLOSE", FT_LINK_CLOSE),
    ("LINK_END", FT_LINK_END),
    ("STREAM_DATA", FT_STREAM_DATA),
    ("STREAM_END", FT_STREAM_END),
    ("STREAM_CREDIT", FT_STREAM_CREDIT),
];

pub const OP_SCHEMA_LIST: i64 = 1;
pub const OP_TABLES_LIST: i64 = 2;
pub const OP_TABLE_SCHEMA: i64 = 3;
pub const OP_EXEC: i64 = 6;
pub const OP_QUERY: i64 = 7;
pub const OP_RPC_SCALAR: i64 = 8;
pub const OP_CATALOG_LIST: i64 = 19;
pub const OP_HAS_FUNCTION: i64 = 23;
pub const OP_SUPPORTS: i64 = 25;
pub const OP_CATALOG_INVALIDATED: i64 = 12;
pub const OP_CATALOGS_CHANGED: i64 = 20;

pub const CAP_SUPPORTS: &str = "supports";
pub const CAP_ATTACHED_INVALIDATIONS: &str = "attached_invalidations";

pub const OPS: &[(&str, i64)] = &[
    ("SCHEMA_LIST", OP_SCHEMA_LIST),
    ("TABLES_LIST", OP_TABLES_LIST),
    ("TABLE_SCHEMA", OP_TABLE_SCHEMA),
    ("EXEC", OP_EXEC),
    ("QUERY", OP_QUERY),
    ("RPC_SCALAR", OP_RPC_SCALAR),
    ("CATALOG_LIST", OP_CATALOG_LIST),
    ("HAS_FUNCTION", OP_HAS_FUNCTION),
    ("SUPPORTS", OP_SUPPORTS),
    ("CATALOG_INVALIDATED", OP_CATALOG_INVALIDATED),
    ("CATALOGS_CHANGED", OP_CATALOGS_CHANGED),
];

#[derive(Debug, thiserror::Error)]
pub enum FrameError {
    #[error("frame header cannot be read: {0}")]
    Unreadable(#[from] rmpv::decode::Error),
    #[error("frame header is not a map")]
    NotAMap,
    #[error("frame header has no integer `t`")]
    NoType,
}

pub struct Header(Vec<(Value, Value)>);

impl Header {
    /// Of a map within another header.
    pub fn of(fields: Vec<(Value, Value)>) -> Self {
        Self(fields)
    }

    pub fn get(&self, key: &str) -> Option<&Value> {
        self.0.iter().find(|(k, _)| k.as_str() == Some(key)).map(|(_, v)| v)
    }

    pub fn int(&self, key: &str) -> Option<i64> {
        self.get(key).and_then(Value::as_i64)
    }

    pub fn str(&self, key: &str) -> Option<&str> {
        self.get(key).and_then(Value::as_str)
    }

    pub fn bool(&self, key: &str) -> Option<bool> {
        self.get(key).and_then(Value::as_bool)
    }

    pub fn strings(&self, key: &str) -> Vec<String> {
        match self.get(key) {
            Some(Value::Array(items)) => items.iter().filter_map(|v| v.as_str().map(str::to_owned)).collect(),
            _ => Vec::new(),
        }
    }

    pub fn frame_type(&self) -> i64 {
        self.int("t").expect("decode checked `t`")
    }
}

pub fn decode(raw: &[u8]) -> Result<(Header, &[u8]), FrameError> {
    let mut cursor = raw;
    let value = rmpv::decode::read_value(&mut cursor)?;
    let Value::Map(entries) = value else {
        return Err(FrameError::NotAMap);
    };
    let header = Header(entries);
    if header.int("t").is_none() {
        return Err(FrameError::NoType);
    }
    Ok((header, cursor))
}

pub fn encode(header: Vec<(&str, Value)>, body: &[u8]) -> Vec<u8> {
    let map = Value::Map(header.into_iter().map(|(k, v)| (Value::from(k), v)).collect());
    let mut out = Vec::new();
    rmpv::encode::write_value(&mut out, &map).expect("writing to a Vec cannot fail");
    out.extend_from_slice(body);
    out
}

pub fn strings<S: AsRef<str>>(items: &[S]) -> Value {
    Value::Array(items.iter().map(|s| Value::from(s.as_ref())).collect())
}

pub fn map(entries: Vec<(&str, Value)>) -> Value {
    Value::Map(entries.into_iter().map(|(k, v)| (Value::from(k), v)).collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    const PACKED_TABLE_SCHEMA_REQ: &[u8] = &[
        134, 161, 116, 1, 162, 105, 100, 3, 162, 111, 112, 3, 162, 110, 115, 1, 166, 115, 99, 104, 101, 109, 97, 164,
        109, 97, 105, 110, 165, 116, 97, 98, 108, 101, 165, 105, 116, 101, 109, 115, 1, 2,
    ];

    #[test]
    fn decodes_pack_frame_output() {
        let (header, body) = decode(PACKED_TABLE_SCHEMA_REQ).unwrap();
        assert_eq!(header.frame_type(), FT_REQ);
        assert_eq!(header.int("op"), Some(OP_TABLE_SCHEMA));
        assert_eq!(header.str("table"), Some("items"));
        assert_eq!(body, &[1, 2]);
    }

    #[test]
    fn encode_round_trips() {
        let raw = encode(vec![("t", FT_RESP_END.into()), ("id", 9.into())], b"xyz");
        let (header, body) = decode(&raw).unwrap();
        assert_eq!(header.int("id"), Some(9));
        assert_eq!(body, b"xyz");
    }

    #[test]
    fn rejects_non_map_header() {
        let mut raw = Vec::new();
        rmpv::encode::write_value(&mut raw, &Value::from(1)).unwrap();
        assert!(matches!(decode(&raw), Err(FrameError::NotAMap)));
    }
}
