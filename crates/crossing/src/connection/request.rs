//! Requests: what the catalog holds and can run, and RPCs.

use futures::FutureExt;
use n6k_fusion_common::functions;
use n6k_fusion_common::types::{Columns, UNSUPPORTED_NAME};
use n6k_fusion_common::wire::types;
use n6k_fusion_protocol::provider::{RpcSignature, Supported, Supports};
use n6k_fusion_scan::calls::runs_for_duckdb;

use super::*;
use crate::extension::{Relation, Slice};
use crate::rpc::{err_frame as err, response};
use n6k_fusion_serving::served::schemas_of;
use n6k_fusion_serving::sql::SqlDialect;

fn comment_of(comment: Option<&String>) -> Value {
    comment.map_or(Value::Nil, |comment| comment.as_str().into())
}

/// A `duckdb_functions()` row (`TABLES_LIST` `functions`).
fn function_row(rpc: &RpcSignature) -> Value {
    map(vec![
        ("schema", rpc.schema.as_str().into()),
        ("name", rpc.name.as_str().into()),
        ("type", "table".into()),
        ("description", Value::Nil),
        ("comment", comment_of(rpc.comment.as_ref())),
        ("parameters", strings(&rpc.params.iter().map(|p| p.name.as_str()).collect::<Vec<_>>())),
        ("parameter_types", strings(&rpc.params.iter().map(|p| p.type_name.as_str()).collect::<Vec<_>>())),
        ("return_type", Value::Nil),
        ("examples", Value::Array(Vec::new())),
    ])
}

/// A `TABLES_LIST` `table_functions` row: one overload, every parameter positional-or-named.
fn table_function_row(rpc: &RpcSignature) -> Value {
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
        ("schema", rpc.schema.as_str().into()),
        ("name", rpc.name.as_str().into()),
        ("type", "table".into()),
        ("comment", comment_of(rpc.comment.as_ref())),
        ("description", Value::Nil),
        ("examples", Value::Array(Vec::new())),
        (
            "overloads",
            Value::Array(vec![map(vec![("params", Value::Array(params)), ("options", Value::Array(Vec::new()))])]),
        ),
    ])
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
        OP_QUERY => "query",
        OP_EXEC => "execute",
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

/// What a plan of `provider`'s may hold: a `Slice` is taken off before it is given that.
async fn supported(provider: &dyn Provider, asked: &Supports) -> Supported {
    let mut supported = provider.supports(asked).await;
    let slice = format!("crossing.{}", Slice::NAME);
    for (name, answer) in asked.relations.iter().zip(&mut supported.relations) {
        *answer |= *name == slice;
    }
    supported
}

/// Whether `provider` runs what DuckDB calls `name`, of arguments of `types`.
async fn has_function(provider: &dyn Provider, name: &str, types: &[String]) -> bool {
    // Of a column whose values are not read: a function takes it as it takes text.
    let parsed = types.iter().map(|of| if of == UNSUPPORTED_NAME { "VARCHAR".parse() } else { of.parse() });
    let Ok(parsed) = parsed.collect::<Result<Vec<_>, _>>() else {
        return false;
    };
    let called = functions::substrait_of_duckdb(name).unwrap_or(name).to_owned();
    let asked = Supports { functions: vec![called], types: types.to_vec(), ..Supports::default() };
    let Supported { functions, types, .. } = provider.supports(&asked).await;
    let is_listed = functions::functions().iter().any(|of| {
        let own = [of.datafusion, functions::substrait_name(of)];
        of.duckdb.iter().chain(&own).any(|own| own.eq_ignore_ascii_case(name))
    });
    // One that the provider then does not run of these types is to run here.
    let runs = match is_listed {
        true => functions::has_function(name, &parsed),
        false => runs_for_duckdb(&name.to_ascii_lowercase(), &parsed),
    };
    runs && functions.into_iter().chain(types).all(|yes| yes)
}

fn resp_end(id: i64, ns: i64) -> Vec<u8> {
    encode(vec![("t", FT_RESP_END.into()), ("id", id.into()), ("ns", ns.into())], &[])
}

impl Connection {
    pub(super) fn cancel_request(&mut self, key: (i64, i64)) {
        let Some(request) = self.requests.get(&key) else {
            return;
        };
        if request.is_over() || request.decided.set(Decided::Cancelled).is_err() {
            return;
        }
        request.task.abort();
        self.requests.remove(&key);
        let (ns, id) = key;
        let _ = self.outbound.send(response(FT_RESP_END, id, ns, vec![("cancelled", true.into())], &[]));
    }

    /// Why no other request may run now, or not as `id`.
    fn may_not_run(&mut self, id: i64, ns: i64) -> Option<Vec<u8>> {
        self.requests.retain(|_, request| !request.is_over());
        if self.requests.contains_key(&(ns, id)) {
            return Some(err(id, ns, "InvalidInputException", &format!("request {id} is still running")));
        }
        if self.requests.len() >= MAX_CONCURRENT_REQS as usize {
            let refusal = format!("too many concurrent requests on this connection (limit {MAX_CONCURRENT_REQS})");
            return Some(err(id, ns, "IOException", &refusal));
        }
        None
    }

    fn answering(&self, id: i64, ns: i64) -> Answering {
        let credits = Arc::new(Semaphore::new(DEFAULT_BATCH_CREDITS as usize));
        let (outbound, idle_timeout) = (self.outbound.clone(), self.served.idle_timeout);
        Answering { ns, id, credits, outbound, idle_timeout, ended: Arc::default() }
    }

    fn run_sql(&mut self, header: &Header, id: i64, ns: i64, planner: Arc<dyn Sql>) -> Vec<Vec<u8>> {
        if let Some(refusal) = self.may_not_run(id, ns) {
            return vec![refusal];
        }
        let gives_rows = header.int("op") == Some(OP_QUERY);
        let Some(sql) = header.str("sql") else {
            let op = if gives_rows { "QUERY" } else { "EXEC" };
            return vec![err(id, ns, "InvalidInputException", &format!("{op} needs sql"))];
        };
        let dialect = match header.get("dialect") {
            None | Some(Value::Nil) => Ok(SqlDialect::default()),
            Some(Value::String(name)) => name.as_str().unwrap_or_default().parse(),
            Some(_) => Err(LinkError::invalid_input("the dialect of SQL is not a string")),
        };
        let dialect = match dialect {
            Ok(dialect) => dialect,
            Err(error) => return vec![err(id, ns, "InvalidInputException", &error.message)],
        };
        let answering = self.answering(id, ns);
        let (credits, ended) = (Arc::clone(&answering.credits), Arc::clone(&answering.ended));
        let decided = Arc::default();
        let asked = Asked {
            sql: sql.to_owned(),
            dialect,
            catalog: self.sessions.get(&ns).map(|session| session.name.clone()),
            gives_rows,
            served: Arc::clone(&self.served),
            scope: self.scope(),
            wants: self.wants.clone(),
            planner,
            answering,
            decided: Arc::clone(&decided),
        };
        let task = self.runtime.spawn(context::scope(self.scope(), asked.run()));
        self.requests.insert((ns, id), InFlight { credits, decided, ended, task });
        Vec::new()
    }

    fn call_rpc(&mut self, header: &Header, id: i64, ns: i64) -> Vec<Vec<u8>> {
        if let Some(refusal) = self.may_not_run(id, ns) {
            return vec![refusal];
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
            if let Some(broken) = broken.iter().find(|of| of.is_rpc && of.schema == schema && of.name == function_name)
            {
                let message = format!("\"{schema}.{function_name}\" cannot be served: {}", broken.told);
                return vec![err(id, ns, "InvalidInputException", &message)];
            }
            let rpcs = session.database.rpcs();
            let Some(rpc) = rpcs.iter().find(|rpc| rpc.schema == schema && rpc.name == function_name) else {
                return vec![err(
                    id,
                    ns,
                    "CatalogException",
                    &format!("Table Function with name {schema}.{function_name} does not exist!"),
                )];
            };
            match bind_arguments(function_name, rpc, args, named) {
                Ok(bound) => Call {
                    function_name: function_name.to_owned(),
                    schema: schema.to_owned(),
                    provider: Arc::clone(&session.database),
                    args: bound,
                    wants: self.wants.clone(),
                    answering: self.answering(id, ns),
                },
                Err(error) => return vec![err(id, ns, error.exception_type, &error.message)],
            }
        };
        let (credits, ended) = (Arc::clone(&call.answering.credits), Arc::clone(&call.answering.ended));
        let mut entry = self.served.events.start(Kind::Request, &self.context);
        entry.note(|event| {
            event.verb = verb_of(OP_RPC_SCALAR);
            event.catalog = Some(self.sessions[&ns].name.clone());
            event.tables = asked_of(header, event.catalog.as_deref());
        });
        let task = self.runtime.spawn(context::scope(self.scope(), call.run(entry)));
        self.requests.insert((ns, id), InFlight { credits, decided: Arc::default(), ended, task });
        Vec::new()
    }

    /// An RPC or SQL that runs is logged when it ends (`Call`, `Asked`), and the rest here.
    pub(super) fn logged_request(&mut self, header: &Header) -> Vec<Vec<u8>> {
        if !self.served.events.wanted() {
            return self.request(header);
        }
        let mut entry = self.served.events.start(Kind::Request, &self.context);
        let session = self.sessions.get(&header.int("ns").unwrap_or(0));
        let catalog = session.map(|session| session.name.clone());
        let replies = self.request(header);
        let op = header.int("op");
        if matches!(op, Some(OP_RPC_SCALAR | OP_QUERY | OP_EXEC)) && replies.is_empty() {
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

    /// The frames of `answer`, or where it has to wait for a remote, none: they are sent once they are there.
    fn answered(&self, answer: impl Future<Output = Vec<Vec<u8>>> + Send + 'static) -> Vec<Vec<u8>> {
        let mut answer = answer.boxed();
        if let Some(frames) = (&mut answer).now_or_never() {
            return frames;
        }
        let outbound = self.outbound.clone();
        self.runtime.spawn(context::scope(self.scope(), async move {
            for frame in answer.await {
                let _ = outbound.send(frame);
            }
        }));
        Vec::new()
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
        let ns = header.int("ns").unwrap_or(NO_SESSION);
        if let (NO_SESSION, Some(OP_QUERY | OP_EXEC), Some(planner)) = (ns, header.int("op"), &self.sql) {
            let planner = Arc::clone(planner);
            return self.run_sql(header, id, ns, planner);
        }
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
        if let (Some(OP_QUERY | OP_EXEC), Some(planner)) = (header.int("op"), &self.sql) {
            let planner = Arc::clone(planner);
            return self.run_sql(header, id, ns, planner);
        }
        let catalog = Arc::clone(&self.sessions[&ns].database);
        match header.int("op") {
            Some(OP_SCHEMA_LIST) => vec![
                encode(
                    vec![
                        ("t", FT_RESP_CHUNK.into()),
                        ("id", id.into()),
                        ("ns", ns.into()),
                        ("schemas", strings(&schemas_of(&*catalog))),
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
                        let column_comments = table.column_comments.iter();
                        let column_comments =
                            column_comments.map(|(name, of)| (name.as_str().into(), of.as_str().into()));
                        map(vec![
                            ("schema", table.schema.as_str().into()),
                            ("name", table.name.as_str().into()),
                            ("verbs", strings(&table.verbs)),
                            ("primary_keys", strings(&table.primary_keys)),
                            ("not_null", Value::Array(Vec::new())),
                            ("row_ids", table.row_ids.into()),
                            ("reading_can_fail", table.reading_can_fail.into()),
                            ("unique_keys", Value::Array(table.unique_keys.iter().map(|k| strings(k)).collect())),
                            ("comment", comment_of(table.comment.as_ref())),
                            ("column_comments", Value::Map(column_comments.collect())),
                        ])
                    })
                    .collect();
                let schemas: Vec<Value> = schemas_of(&*catalog)
                    .into_iter()
                    .filter(|schema| only.is_none_or(|o| o == schema))
                    .map(|schema| {
                        map(vec![("name", schema.into()), ("verbs", Value::Array(Vec::new())), ("comment", Value::Nil)])
                    })
                    .collect();
                let mut rpcs = catalog.rpcs();
                rpcs.retain(|rpc| only.is_none_or(|o| o == rpc.schema));
                let mut chunk = vec![
                    ("t", FT_RESP_CHUNK.into()),
                    ("id", id.into()),
                    ("ns", ns.into()),
                    ("tables", Value::Array(tables)),
                    ("schemas", Value::Array(schemas)),
                    ("functions", Value::Array(rpcs.iter().map(function_row).collect())),
                ];
                if header.bool("table_functions") == Some(true) {
                    chunk.push(("table_functions", Value::Array(rpcs.iter().map(table_function_row).collect())));
                }
                vec![encode(chunk, &[]), resp_end(id, ns)]
            }
            Some(OP_TABLE_SCHEMA) => {
                let (Some(schema), Some(name)) = (header.str("schema"), header.str("table")) else {
                    return vec![err(id, ns, "InvalidInputException", "TABLE_SCHEMA needs schema and table")];
                };
                let table = catalog.tables().into_iter().find(|table| table.schema == schema && table.name == name);
                let Some(table) = table else {
                    let missing = format!("Table with name {schema}.{name} does not exist!");
                    return vec![err(id, ns, "CatalogException", &missing)];
                };
                match Columns::try_from(table.columns.as_ref()) {
                    Ok(columns) => vec![
                        encode(
                            vec![("t", FT_RESP_SCHEMA.into()), ("id", id.into()), ("ns", ns.into())],
                            &types::ipc(&columns),
                        ),
                        resp_end(id, ns),
                    ],
                    Err(error) => vec![err(id, ns, "NotImplementedException", &error.to_string())],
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
                    let name = name.to_owned();
                    self.answered(async move {
                        let exists = has_function(&*catalog, &name, &args).await;
                        vec![encode(
                            vec![
                                ("t", FT_RESP_END.into()),
                                ("id", id.into()),
                                ("ns", ns.into()),
                                ("exists", exists.into()),
                            ],
                            &[],
                        )]
                    })
                }
                _ => vec![err(id, ns, "InvalidInputException", "HAS_FUNCTION needs a function name")],
            },
            Some(OP_SUPPORTS) => {
                let functions = header.get("functions").and_then(Value::as_array).map_or(&[][..], Vec::as_slice);
                let Some(functions) = functions.iter().map(Value::as_str).collect::<Option<Vec<_>>>() else {
                    return vec![err(id, ns, "InvalidInputException", "the functions of SUPPORTS are not all names")];
                };
                let asked = Supports {
                    relations: header.strings("relations"),
                    functions: functions.into_iter().map(str::to_owned).collect(),
                    types: header.strings("types"),
                };
                self.answered(async move {
                    let Supported { relations, functions, types } = supported(&*catalog, &asked).await;
                    let answers = |each: Vec<bool>| Value::Array(each.into_iter().map(Value::from).collect());
                    vec![encode(
                        vec![
                            ("t", FT_RESP_END.into()),
                            ("id", id.into()),
                            ("ns", ns.into()),
                            ("relations", answers(relations)),
                            ("functions", answers(functions)),
                            ("types", answers(types)),
                        ],
                        &[],
                    )]
                })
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
