//! Requests: what the catalog holds, and RPCs.

use super::*;
use n6k_fusion_core::functions;
use n6k_fusion_core::types::{Type, UNSUPPORTED_NAME};

use crate::reader::RELATIONS;

/// A `duckdb_functions()` row (`TABLES_LIST` `functions`).
fn function_row(schema: &str, name: &str, rpc: &Rpc) -> Value {
    map(vec![
        ("schema", schema.into()),
        ("name", name.into()),
        ("type", "table".into()),
        ("description", Value::Nil),
        ("comment", Value::Nil),
        ("parameters", strings(&rpc.params.iter().map(|p| p.name.as_str()).collect::<Vec<_>>())),
        ("parameter_types", strings(&rpc.params.iter().map(|p| p.type_name.as_str()).collect::<Vec<_>>())),
        ("return_type", Value::Nil),
        ("examples", Value::Array(Vec::new())),
    ])
}

/// A `TABLES_LIST` `table_functions` row: one overload, every parameter positional-or-named.
fn table_function_row(schema: &str, name: &str, rpc: &Rpc) -> Value {
    let params = rpc
        .params
        .iter()
        .map(|p| {
            map(vec![
                ("name", p.name.as_str().into()),
                ("kind", "standard".into()),
                ("type", p.type_name.as_str().into()),
                ("default", p.default.as_deref().map_or(Value::Nil, Value::from)),
            ])
        })
        .collect();
    map(vec![
        ("schema", schema.into()),
        ("name", name.into()),
        ("type", "table".into()),
        ("comment", Value::Nil),
        ("description", Value::Nil),
        ("examples", Value::Array(Vec::new())),
        (
            "overloads",
            Value::Array(vec![map(vec![("params", Value::Array(params)), ("options", Value::Array(Vec::new()))])]),
        ),
    ])
}

/// As a type a client names: such a column is held as its text, and what it may be given to is checked where it is.
fn type_of(name: &str) -> Result<Type, <Type as std::str::FromStr>::Err> {
    if name == UNSUPPORTED_NAME { Ok(Type::Text) } else { name.parse() }
}

fn verb_of(op: i64) -> Option<&'static str> {
    Some(match op {
        OP_CATALOG_LIST => "list databases",
        OP_SCHEMA_LIST => "list schemas",
        OP_TABLES_LIST => "list tables",
        OP_TABLE_SCHEMA => "describe",
        OP_HAS_FUNCTION => "has function",
        OP_SUPPORTS => "supports",
        OP_RPC_SCALAR => "call",
        _ => return None,
    })
}

/// The table or RPC a request names.
fn asked_of(header: &Header, catalog: Option<&str>) -> Vec<String> {
    let named = match header.int("op") {
        Some(OP_TABLE_SCHEMA) => header.str("table"),
        Some(OP_RPC_SCALAR) => header.str("function"),
        _ => None,
    };
    let schema = header.str("schema").unwrap_or("main");
    named.map(|name| format!("{}.{schema}.{name}", catalog.unwrap_or_default())).into_iter().collect()
}

fn resp_end(id: i64, ns: i64) -> Vec<u8> {
    encode(vec![("t", FT_RESP_END.into()), ("id", id.into()), ("ns", ns.into())], &[])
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

impl Connection {
    pub(super) fn cancel_request(&mut self, key: (i64, i64)) {
        let Some(request) = self.requests.remove(&key) else {
            return;
        };
        if request.task.is_finished() {
            return;
        }
        request.task.abort();
        let (ns, id) = key;
        let _ = self.outbound.send(encode(
            vec![("t", FT_RESP_END.into()), ("id", id.into()), ("ns", ns.into()), ("cancelled", true.into())],
            &[],
        ));
    }

    fn call_rpc(&mut self, header: &Header, id: i64, ns: i64) -> Vec<Vec<u8>> {
        self.requests.retain(|_, request| !request.task.is_finished());
        if self.requests.contains_key(&(ns, id)) {
            return vec![err(id, ns, "InvalidInputException", &format!("request {id} is still running"))];
        }
        if self.requests.len() >= MAX_CONCURRENT_REQS as usize {
            let refusal = format!("too many concurrent requests on this connection (limit {MAX_CONCURRENT_REQS})");
            return vec![err(id, ns, "IOException", &refusal)];
        }
        let Some(function_name) = header.str("function") else {
            return vec![err(id, ns, "InvalidInputException", "RPC_SCALAR needs a function")];
        };
        let schema = header.str("schema").unwrap_or("main");
        let args = match header.get("args") {
            Some(Value::Array(args)) => args.as_slice(),
            None | Some(Value::Nil) => &[],
            Some(_) => return vec![err(id, ns, "InvalidInputException", "the args of RPC_SCALAR are not a list")],
        };
        let named = match header.get("named") {
            Some(Value::Map(named)) => named.as_slice(),
            None | Some(Value::Nil) => &[],
            Some(_) => return vec![err(id, ns, "InvalidInputException", "the named of RPC_SCALAR are not a map")],
        };
        let call = {
            let session = &self.sessions[&ns];
            let broken = session.database.unservable();
            if let Some(broken) = broken.iter().find(|of| of.is_rpc && of.is(schema, function_name)) {
                return vec![err(id, ns, "InvalidInputException", &broken.message(&session.name))];
            }
            let Some(rpc) = session.database.rpc(schema, function_name) else {
                return vec![err(
                    id,
                    ns,
                    "CatalogException",
                    &format!("Table Function with name {schema}.{function_name} does not exist!"),
                )];
            };
            match bind_arguments(function_name, &rpc, args, named) {
                Ok(bound) => Call {
                    ns,
                    id,
                    function_name: function_name.to_owned(),
                    function: Arc::clone(&rpc.function),
                    args: bound,
                    credits: Arc::new(Semaphore::new(DEFAULT_BATCH_CREDITS as usize)),
                    outbound: self.outbound.clone(),
                },
                Err(error) => return vec![err(id, ns, error.exception_type, &error.message)],
            }
        };
        let credits = Arc::clone(&call.credits);
        let mut entry = self.served.events.start(Kind::Request, &self.context);
        entry.note(|event| {
            event.verb = verb_of(OP_RPC_SCALAR);
            event.catalog = Some(self.sessions[&ns].name.clone());
            event.tables = asked_of(header, event.catalog.as_deref());
        });
        let task = self.runtime.spawn(context::scope(self.scope(), call.run(entry)));
        self.requests.insert((ns, id), InFlight { credits, task });
        Vec::new()
    }

    /// An RPC that runs is logged when it ends (`Call`), and the rest here.
    pub(super) fn logged_request(&mut self, header: &Header) -> Vec<Vec<u8>> {
        if !self.served.events.wanted() {
            return self.request(header);
        }
        let mut entry = self.served.events.start(Kind::Request, &self.context);
        let session = self.sessions.get(&header.int("ns").unwrap_or(0));
        let catalog = session.map(|session| session.name.clone());
        let replies = self.request(header);
        let op = header.int("op");
        if op == Some(OP_RPC_SCALAR) && replies.is_empty() {
            entry.forget();
            return replies;
        }
        entry.note(|event| {
            event.verb = op.and_then(verb_of);
            event.tables = asked_of(header, catalog.as_deref());
            event.catalog = catalog;
        });
        let refused = replies.first().and_then(|frame| decode(frame).ok()).filter(|(h, _)| h.frame_type() == FT_ERR);
        match refused {
            Some((header, _)) => {
                entry.end(Outcome::Error, Some(header.str("exception_message").unwrap_or_default().to_owned()));
            }
            None => entry.end(Outcome::Ok, None),
        }
        replies
    }

    fn request(&mut self, header: &Header) -> Vec<Vec<u8>> {
        let id = header.int("id").unwrap_or(0);
        if header.int("op") == Some(OP_CATALOG_LIST) {
            let names: Vec<String> = self.served.names(&self.context);
            return vec![
                encode(vec![("t", FT_RESP_CHUNK.into()), ("id", id.into()), ("catalogs", strings(&names))], &[]),
                encode(vec![("t", FT_RESP_END.into()), ("id", id.into())], &[]),
            ];
        }
        let ns = header.int("ns").unwrap_or(0);
        if !self.sessions.contains_key(&ns) {
            return vec![err(id, ns, "IOException", &format!("ns {ns} is not open"))];
        }
        if let Err(error) = self.refresh_sessions() {
            return vec![err(id, ns, "PermissionException", &error)];
        }
        if let Some(why) = &self.sessions[&ns].gone {
            return vec![err(id, ns, "IOException", why)];
        }
        if header.int("op") == Some(OP_RPC_SCALAR) {
            return self.call_rpc(header, id, ns);
        }
        let catalog = Arc::clone(&self.sessions[&ns].database);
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
                    .into_iter()
                    .filter(|table| only.is_none_or(|o| o == table.schema))
                    .map(|table| {
                        map(vec![
                            ("schema", table.schema.as_str().into()),
                            ("name", table.name.as_str().into()),
                            ("verbs", strings(&table.verbs)),
                            ("primary_keys", strings(&table.primary_keys)),
                            ("not_null", Value::Array(Vec::new())),
                            ("row_ids", table.row_ids.into()),
                            ("unique_keys", Value::Array(table.unique_keys.iter().map(|k| strings(k)).collect())),
                            ("comment", Value::Nil),
                            ("column_comments", Value::Map(Vec::new())),
                        ])
                    })
                    .collect();
                let schemas: Vec<Value> = catalog
                    .schemas()
                    .into_iter()
                    .filter(|schema| only.is_none_or(|o| o == schema))
                    .map(|schema| {
                        map(vec![("name", schema.into()), ("verbs", Value::Array(Vec::new())), ("comment", Value::Nil)])
                    })
                    .collect();
                let rpcs: Vec<(String, String, Arc<Rpc>)> =
                    catalog.rpcs().into_iter().filter(|(schema, _, _)| only.is_none_or(|o| o == schema)).collect();
                let mut chunk = vec![
                    ("t", FT_RESP_CHUNK.into()),
                    ("id", id.into()),
                    ("ns", ns.into()),
                    ("tables", Value::Array(tables)),
                    ("schemas", Value::Array(schemas)),
                    ("functions", Value::Array(rpcs.iter().map(|(s, n, r)| function_row(s, n, r)).collect())),
                ];
                if header.bool("table_functions") == Some(true) {
                    let rows = rpcs.iter().map(|(s, n, r)| table_function_row(s, n, r)).collect();
                    chunk.push(("table_functions", Value::Array(rows)));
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
                            &crate::types::ipc(&table.columns),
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
            Some(OP_HAS_FUNCTION) => match header.str("name") {
                Some(name) if !name.is_empty() => {
                    let args = header.strings("args");
                    if header.get("args").and_then(Value::as_array).is_some_and(|given| given.len() != args.len()) {
                        return vec![err(
                            id,
                            ns,
                            "InvalidInputException",
                            "the args of HAS_FUNCTION are not all types",
                        )];
                    }
                    let types = args.iter().map(|a| type_of(a)).collect::<Result<Vec<Type>, _>>();
                    let exists = types.is_ok_and(|types| functions::has_function(name, &types));
                    vec![encode(
                        vec![
                            ("t", FT_RESP_END.into()),
                            ("id", id.into()),
                            ("ns", ns.into()),
                            ("exists", exists.into()),
                        ],
                        &[],
                    )]
                }
                _ => vec![err(id, ns, "InvalidInputException", "HAS_FUNCTION needs a function name")],
            },
            Some(OP_SUPPORTS) => {
                let functions = header.get("functions").and_then(Value::as_array).map_or(&[][..], Vec::as_slice);
                let Some(functions) = functions.iter().map(Value::as_str).collect::<Option<Vec<_>>>() else {
                    return vec![err(id, ns, "InvalidInputException", "the functions of SUPPORTS are not all names")];
                };
                let relations = header.strings("relations");
                let types = header.strings("types");
                let answers = |each: Vec<bool>| Value::Array(each.into_iter().map(Value::from).collect());
                vec![encode(
                    vec![
                        ("t", FT_RESP_END.into()),
                        ("id", id.into()),
                        ("ns", ns.into()),
                        ("relations", answers(relations.iter().map(|r| RELATIONS.contains(&r.as_str())).collect())),
                        ("functions", answers(functions.into_iter().map(functions::has_substrait).collect())),
                        ("types", answers(types.iter().map(|t| type_of(t).is_ok()).collect())),
                    ],
                    &[],
                )]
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
