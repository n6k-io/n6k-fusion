use std::collections::BTreeSet;
use std::sync::{Arc, RwLock};

use rmpv::Value;

use crate::catalog::Catalog;
use crate::frame::*;

const SERVER_HELLO_CAPS: &[&str] = &["crossing"];
const SERVER_OPEN_CAPS: &[&str] = &[];

#[derive(Debug, thiserror::Error)]
pub enum ProtocolError {
    #[error(transparent)]
    Frame(#[from] FrameError),
    #[error("handshake rejected")]
    HandshakeRejected,
    #[error("frame type {0} is not one a client sends")]
    UnexpectedFrame(i64),
    #[error("frame for link {link} on ns {ns}, which was never opened")]
    UnknownLink { ns: i64, link: i64 },
}

/// On `Err`, send the frames and then close the socket.
pub type Reply = Result<Vec<Vec<u8>>, (Vec<Vec<u8>>, ProtocolError)>;

pub struct Connection {
    catalog: Arc<RwLock<Catalog>>,
    greeted: bool,
    sessions: BTreeSet<i64>,
    refused_links: BTreeSet<(i64, i64)>,
}

fn intersect(offered: &[String], ours: &[&str]) -> Vec<String> {
    ours.iter().filter(|c| offered.iter().any(|o| o == *c)).map(|c| (*c).to_owned()).collect()
}

fn hello_err(message: &str) -> Vec<u8> {
    encode(
        vec![
            ("t", FT_HELLO_ERR.into()),
            ("exception_type", "IOException".into()),
            ("exception_message", message.into()),
        ],
        &[],
    )
}

fn err(id: i64, ns: i64, exception_type: &str, message: &str) -> Vec<u8> {
    encode(
        vec![
            ("t", FT_ERR.into()),
            ("id", id.into()),
            ("ns", ns.into()),
            ("exception_type", exception_type.into()),
            ("exception_message", message.into()),
        ],
        &[],
    )
}

fn resp_end(id: i64, ns: i64) -> Vec<u8> {
    encode(vec![("t", FT_RESP_END.into()), ("id", id.into()), ("ns", ns.into())], &[])
}

impl Connection {
    pub fn new(catalog: Arc<RwLock<Catalog>>) -> Self {
        Self {
            catalog,
            greeted: false,
            sessions: BTreeSet::new(),
            refused_links: BTreeSet::new(),
        }
    }

    pub fn receive(&mut self, raw: &[u8]) -> Reply {
        let (header, _body) = match decode(raw) {
            Ok(decoded) => decoded,
            Err(e) if !self.greeted => return Err((vec![hello_err(&e.to_string())], e.into())),
            Err(e) => return Err((Vec::new(), e.into())),
        };
        if !self.greeted {
            return self.hello(&header);
        }
        Ok(match header.frame_type() {
            FT_HELLO => vec![hello_err("second FT_HELLO on this connection")],
            FT_OPEN => vec![self.open(&header)],
            FT_PING => {
                let mut pong = vec![("t", FT_PONG.into())];
                if let Some(id) = header.int("id") {
                    pong.push(("id", id.into()));
                }
                vec![encode(pong, &[])]
            }
            FT_REQ => self.request(&header),
            // Every response is complete when sent, so there is nothing to cancel or pace.
            FT_CANCEL | FT_CREDIT | FT_PONG => Vec::new(),
            FT_LINK_OPEN => vec![self.refuse_link(&header)],
            FT_LINK_CANCEL | FT_LINK_CLOSE | FT_STREAM_DATA | FT_STREAM_END | FT_STREAM_CREDIT => {
                let key = (header.int("ns").unwrap_or(0), header.int("link").unwrap_or(0));
                if !self.refused_links.contains(&key) {
                    return Err((Vec::new(), ProtocolError::UnknownLink { ns: key.0, link: key.1 }));
                }
                if header.frame_type() == FT_LINK_CLOSE {
                    self.refused_links.remove(&key);
                }
                Vec::new()
            }
            t => return Err((Vec::new(), ProtocolError::UnexpectedFrame(t))),
        })
    }

    fn refuse_link(&mut self, header: &Header) -> Vec<u8> {
        let ns = header.int("ns").unwrap_or(0);
        let link = header.int("link").unwrap_or(0);
        self.refused_links.insert((ns, link));
        encode(
            vec![
                ("t", FT_LINK_END.into()),
                ("ns", ns.into()),
                ("link", link.into()),
                ("exception_type", "Not implemented".into()),
                ("exception_message", "n6k-fusion: reads are not served yet".into()),
            ],
            &[],
        )
    }

    fn hello(&mut self, header: &Header) -> Reply {
        let reject = |message: String| Err((vec![hello_err(&message)], ProtocolError::HandshakeRejected));
        if header.frame_type() != FT_HELLO {
            return reject("first frame must be FT_HELLO".into());
        }
        match header.int("protocol_version") {
            Some(PROTOCOL_VERSION) => {}
            Some(v) => return reject(format!("protocol_version {v} is not {PROTOCOL_VERSION}")),
            None => return reject("FT_HELLO has no protocol_version".into()),
        }
        self.greeted = true;
        let caps = intersect(&header.strings("capabilities"), SERVER_HELLO_CAPS);
        Ok(vec![encode(
            vec![
                ("t", FT_HELLO_ACK.into()),
                ("protocol_version", PROTOCOL_VERSION.into()),
                ("capabilities", strings(&caps)),
            ],
            &[],
        )])
    }

    fn open(&mut self, header: &Header) -> Vec<u8> {
        let ns = header.int("ns").unwrap_or(0);
        let open_err = |message: &str| {
            encode(
                vec![
                    ("t", FT_OPEN_ERR.into()),
                    ("ns", ns.into()),
                    ("exception_type", "IOException".into()),
                    ("exception_message", message.into()),
                ],
                &[],
            )
        };
        if ns == 0 {
            return open_err("ns 0 is reserved");
        }
        if header.str("catalog").is_none() {
            return open_err("FT_OPEN has no catalog");
        }
        if !self.sessions.insert(ns) {
            return open_err("ns is already open");
        }
        let caps = intersect(&header.strings("capabilities"), SERVER_OPEN_CAPS);
        encode(
            vec![
                ("t", FT_OPEN_ACK.into()),
                ("ns", ns.into()),
                ("max_concurrent_reqs", MAX_CONCURRENT_REQS.into()),
                ("default_batch_credits", DEFAULT_BATCH_CREDITS.into()),
                ("capabilities", strings(&caps)),
            ],
            &[],
        )
    }

    fn request(&self, header: &Header) -> Vec<Vec<u8>> {
        let id = header.int("id").unwrap_or(0);
        let ns = header.int("ns").unwrap_or(0);
        if !self.sessions.contains(&ns) {
            return vec![err(id, ns, "IOException", &format!("ns {ns} is not open"))];
        }
        let catalog = self.catalog.read().expect("catalog lock poisoned");
        match header.int("op") {
            Some(OP_SCHEMA_LIST) => vec![
                encode(
                    vec![
                        ("t", FT_RESP_CHUNK.into()),
                        ("id", id.into()),
                        ("ns", ns.into()),
                        ("schemas", strings(&catalog.schemas())),
                    ],
                    &[],
                ),
                resp_end(id, ns),
            ],
            Some(OP_TABLES_LIST) => {
                let only = header.str("schema");
                let tables: Vec<Value> = catalog
                    .tables()
                    .filter(|(schema, _, _)| only.is_none_or(|o| o == *schema))
                    .map(|(schema, name, table)| {
                        map(vec![
                            ("schema", schema.into()),
                            ("name", name.into()),
                            ("verbs", strings(&["select"])),
                            ("primary_keys", strings(&table.primary_keys)),
                            ("not_null", Value::Array(Vec::new())),
                            ("row_ids", false.into()),
                            ("unique_keys", Value::Array(Vec::new())),
                            ("comment", Value::Nil),
                            ("column_comments", Value::Map(Vec::new())),
                        ])
                    })
                    .collect();
                let schemas: Vec<Value> = catalog
                    .schemas()
                    .into_iter()
                    .filter(|schema| only.is_none_or(|o| o == *schema))
                    .map(|schema| {
                        map(vec![
                            ("name", schema.into()),
                            ("verbs", Value::Array(Vec::new())),
                            ("comment", Value::Nil),
                        ])
                    })
                    .collect();
                let mut chunk = vec![
                    ("t", FT_RESP_CHUNK.into()),
                    ("id", id.into()),
                    ("ns", ns.into()),
                    ("tables", Value::Array(tables)),
                    ("schemas", Value::Array(schemas)),
                    ("functions", Value::Array(Vec::new())),
                ];
                if header.bool("table_functions") == Some(true) {
                    chunk.push(("table_functions", Value::Array(Vec::new())));
                }
                vec![encode(chunk, &[]), resp_end(id, ns)]
            }
            Some(OP_TABLE_SCHEMA) => {
                let (Some(schema), Some(name)) = (header.str("schema"), header.str("table")) else {
                    return vec![err(id, ns, "InvalidInputException", "TABLE_SCHEMA needs schema and table")];
                };
                match catalog.table(schema, name) {
                    Some(table) => vec![
                        encode(
                            vec![("t", FT_RESP_SCHEMA.into()), ("id", id.into()), ("ns", ns.into())],
                            &table.schema_ipc,
                        ),
                        resp_end(id, ns),
                    ],
                    None => vec![err(
                        id,
                        ns,
                        "CatalogException",
                        &format!("Table with name {schema}.{name} does not exist!"),
                    )],
                }
            }
            op => vec![err(
                id,
                ns,
                "NotImplementedException",
                &format!("op {} is not served", op.map_or("<none>".into(), |o| o.to_string())),
            )],
        }
    }
}
