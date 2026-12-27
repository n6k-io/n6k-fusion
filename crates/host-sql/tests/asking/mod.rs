//! A client that asks SQL.

use std::sync::Arc;

use datafusion::arrow::ipc::reader::StreamReader;
use datafusion::arrow::record_batch::RecordBatch;
use n6k_fusion_common::context::Context;
use n6k_fusion_crossing::frame::*;
use n6k_fusion_crossing::served::Served;
use n6k_fusion_host_sql::Planner;
use n6k_fusion_testing::client::Client;
use rmpv::Value;

pub async fn joined(served: &Arc<Served>, catalogs: &[&str]) -> Client {
    Client::with_sql(served, Context::default(), catalogs, Arc::new(Planner)).await
}

/// The `ns` of a frame, which has none for 0.
pub fn on(ns: i64) -> Vec<(&'static str, Value)> {
    if ns == 0 { Vec::new() } else { vec![("ns", ns.into())] }
}

pub fn ask(client: &mut Client, (ns, id): (i64, i64), op: i64, sql: &str) {
    let request = [("t", FT_REQ), ("id", id), ("op", op)].map(|(key, value)| (key, Value::from(value)));
    client.send([request.to_vec(), on(ns), vec![("sql", sql.into())]].concat(), &[]);
}

pub type Answer = Result<(Vec<RecordBatch>, Header), (String, String)>;

/// Takes every chunk of the one request that is running.
pub async fn answer(client: &mut Client, (ns, id): (i64, i64)) -> Answer {
    let mut arrow = Vec::new();
    loop {
        let (header, body) = client.recv().await;
        assert_eq!((header.int("ns"), header.int("id")), ((ns != 0).then_some(ns), Some(id)));
        match header.frame_type() {
            FT_RESP_SCHEMA => arrow.extend(body),
            FT_RESP_CHUNK => {
                arrow.extend(body);
                let credit = vec![("t", FT_CREDIT.into()), ("id", id.into()), ("n", 1.into())];
                client.send([credit, on(ns)].concat(), &[]);
            }
            FT_RESP_END => {
                let batches = match arrow.is_empty() {
                    true => Vec::new(),
                    false => StreamReader::try_new(&arrow[..], None).unwrap().collect::<Result<_, _>>().unwrap(),
                };
                return Ok((batches, header));
            }
            FT_ERR => {
                let said = |key| header.str(key).unwrap().to_owned();
                return Err((said("exception_type"), said("exception_message")));
            }
            other => panic!("frame type {other}"),
        }
    }
}

pub async fn query(client: &mut Client, sql: &str) -> Vec<RecordBatch> {
    ask(client, (1, 1), OP_QUERY, sql);
    answer(client, (1, 1)).await.unwrap_or_else(|e| panic!("{sql}: {e:?}")).0
}

pub async fn refused(client: &mut Client, op: i64, sql: &str) -> (String, String) {
    ask(client, (1, 1), op, sql);
    answer(client, (1, 1)).await.map(|_| ()).expect_err(sql)
}
