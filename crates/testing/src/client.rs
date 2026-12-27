//! Speaks to a `Connection` frame by frame, so that a real client's own rules do not stand in for the server's.

use std::collections::{HashMap, VecDeque};
use std::io::Cursor;
use std::sync::Arc;
use std::time::Duration;

use arrow::ipc::reader::StreamReader;
use arrow::ipc::writer::StreamWriter;
use arrow::record_batch::RecordBatch;
use n6k_fusion_common::context::Context;
use n6k_fusion_crossing::QueuedFrame;
use n6k_fusion_crossing::connection::{Connection, ProtocolError};
use n6k_fusion_crossing::frame::*;
use n6k_fusion_crossing::served::Served;
use n6k_fusion_crossing::sql::Sql;
use rmpv::Value;
use serde_json::Value as Json;
use tokio::runtime::Handle;
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};
use tokio::time::timeout;

use crate::plans::captured;

const PATIENCE: Duration = Duration::from_secs(5);
pub const CONTROL: i64 = 0;
/// The first stream that carries rows to the server.
pub const ROWS: i64 = 1 + (1 << 16);

/// `(ns, link)`
pub type Link = (i64, i64);

pub struct Client {
    connection: Connection,
    replies: VecDeque<Vec<u8>>,
    outbound: UnboundedReceiver<QueuedFrame>,
    links: i64,
    patience: Duration,
}

impl Client {
    /// One that has not said hello.
    pub fn silent(served: &Arc<Served>, context: Context) -> Self {
        let (sender, outbound) = unbounded_channel();
        let connection = Connection::new(Arc::clone(served), context, Handle::current(), sender);
        Self { connection, replies: VecDeque::new(), outbound, links: 0, patience: PATIENCE }
    }

    /// Has each of `catalogs` open, on ns 1, 2, ….
    pub async fn with_context(served: &Arc<Served>, context: Context, catalogs: &[&str]) -> Self {
        let mut client = Self::silent(served, context);
        client.join(catalogs).await;
        client
    }

    /// As `with_context`, of a server that reads SQL.
    pub async fn with_sql(served: &Arc<Served>, context: Context, catalogs: &[&str], sql: Arc<dyn Sql>) -> Self {
        let mut client = Self::silent(served, context);
        client.connection = client.connection.with_sql(sql);
        client.join(catalogs).await;
        client
    }

    async fn join(&mut self, catalogs: &[&str]) {
        self.hello().await;
        for (catalog, ns) in catalogs.iter().zip(1..) {
            let answer = self.open(ns, catalog).await;
            assert_eq!(answer.frame_type(), FT_OPEN_ACK, "{:?}", answer.str("exception_message"));
        }
    }

    pub async fn new(served: &Arc<Served>, catalogs: &[&str]) -> Self {
        Self::with_context(served, Context::default(), catalogs).await
    }

    /// From now on, waits `seconds` for an answer.
    pub fn with_patience(&mut self, seconds: u64) -> &mut Self {
        self.patience = Duration::from_secs(seconds);
        self
    }

    /// An error closes the socket, once the replies that came with it are sent.
    pub fn raw(&mut self, frame: &[u8]) -> Result<(), ProtocolError> {
        let (replies, closed) = match self.connection.receive(frame) {
            Ok(replies) => (replies, Ok(())),
            Err((replies, error)) => (replies, Err(error)),
        };
        self.replies.extend(replies);
        closed
    }

    pub fn send(&mut self, header: Vec<(&str, Value)>, body: &[u8]) {
        self.raw(&encode(header, body)).expect("the server closed the socket");
    }

    /// What the server has already answered, if anything.
    pub fn answered(&mut self) -> Option<(Header, Vec<u8>)> {
        let frame = self.replies.pop_front().or_else(|| self.outbound.try_recv().ok().map(|sent| sent.bytes))?;
        let (header, body) = decode(&frame).unwrap();
        Some((header, body.to_vec()))
    }

    pub async fn recv(&mut self) -> (Header, Vec<u8>) {
        if let Some(answered) = self.answered() {
            return answered;
        }
        let frame = timeout(self.patience, self.outbound.recv()).await.expect("the server does not answer");
        let frame = frame.expect("the connection is gone").bytes;
        let (header, body) = decode(&frame).unwrap();
        (header, body.to_vec())
    }

    pub async fn hello(&mut self) {
        self.send(vec![("t", FT_HELLO.into()), ("protocol_version", PROTOCOL_VERSION.into())], &[]);
        assert_eq!(self.recv().await.0.frame_type(), FT_HELLO_ACK);
    }

    pub async fn open(&mut self, ns: i64, catalog: &str) -> Header {
        let capabilities = strings(&["catalog_plans"]);
        let open =
            vec![("t", FT_OPEN.into()), ("ns", ns.into()), ("catalog", catalog.into()), ("capabilities", capabilities)];
        self.send(open, &[]);
        self.recv().await.0
    }

    pub async fn still_answers(&mut self) {
        self.send(vec![("t", FT_PING.into()), ("id", 77.into())], &[]);
        loop {
            let (header, _) = self.recv().await;
            if header.frame_type() == FT_PONG {
                return assert_eq!(header.int("id"), Some(77));
            }
        }
    }

    pub fn link(&mut self, ns: i64, txn: Option<&str>) -> Link {
        self.links += 1;
        let mut open = vec![("t", FT_LINK_OPEN.into()), ("ns", ns.into()), ("link", self.links.into())];
        open.extend(txn.map(|txn| ("txn", txn.into())));
        self.send(open, &[]);
        (ns, self.links)
    }

    /// A frame on `link` that has no body: a cancel, a close, the end of a stream.
    pub fn on(&mut self, frame_type: i64, link: Link, rest: Vec<(&str, Value)>) {
        let mut header = vec![("t", frame_type.into()), ("ns", link.0.into()), ("link", link.1.into())];
        header.extend(rest);
        self.send(header, &[]);
    }

    pub fn data(&mut self, link: Link, stream: i64, fin: bool, body: &[u8]) {
        let header = vec![
            ("t", FT_STREAM_DATA.into()),
            ("ns", link.0.into()),
            ("link", link.1.into()),
            ("stream", stream.into()),
            ("fin", fin.into()),
        ];
        self.send(header, body);
    }

    pub fn control(&mut self, link: Link, text: &str) {
        self.data(link, CONTROL, true, &payload(text, &[]));
    }

    /// The rows `link` sends until its statement or transaction is over, or its error.
    pub async fn reply(&mut self, link: Link) -> Result<Vec<RecordBatch>, String> {
        let mut arrow = Vec::new();
        let mut pieces: HashMap<Option<i64>, Vec<u8>> = HashMap::new();
        loop {
            let (header, mut body) = self.recv().await;
            let (ns, on) = (header.int("ns"), header.int("link"));
            assert_eq!(
                (ns, on),
                (Some(link.0), Some(link.1)),
                "{}, {:?}",
                header.frame_type(),
                header.str("exception_message")
            );
            if header.frame_type() == FT_STREAM_DATA {
                let whole = pieces.entry(header.int("stream")).or_default();
                whole.append(&mut body);
                if header.bool("fin") != Some(true) {
                    continue;
                }
                body = std::mem::take(whole);
            }
            match (header.frame_type(), header.int("stream")) {
                (FT_LINK_END, _) => match header.str("exception_message") {
                    Some(error) => return Err(error.to_owned()),
                    None => break,
                },
                (FT_STREAM_DATA, Some(CONTROL)) => match split(&body) {
                    ("DONE", _) => break,
                    (error, _) => return Err(error.to_owned()),
                },
                (FT_STREAM_DATA, Some(stream)) => {
                    arrow.extend_from_slice(split(&body).1);
                    self.on(FT_STREAM_CREDIT, link, vec![("stream", stream.into()), ("n", 1.into())]);
                }
                _ => {}
            }
        }
        if arrow.is_empty() {
            return Ok(Vec::new());
        }
        Ok(StreamReader::try_new(Cursor::new(arrow), None).unwrap().collect::<Result<_, _>>().unwrap())
    }

    /// A statement in a transaction that goes on.
    pub async fn run(&mut self, link: Link, plan: &Json) -> Result<Vec<RecordBatch>, String> {
        self.control(link, &format!("PLAN\n0\n1\n0\n{plan}"));
        self.reply(link).await
    }

    /// A statement that is all of its transaction, on a link of its own.
    pub async fn alone(&mut self, ns: i64, plan: &Json) -> Result<Vec<RecordBatch>, String> {
        let link = self.link(ns, None);
        self.control(link, &format!("PLAN\n1\n1\n0\n{plan}"));
        self.reply(link).await
    }

    pub fn insert_with(&mut self, link: Link, plan: &Json, arrow: &[u8]) {
        self.control(link, &format!("PLAN\n0\n1\n0\n{plan}"));
        self.data(link, ROWS, true, &payload("0 0 0 0", arrow));
        self.on(FT_STREAM_END, link, vec![("stream", ROWS.into())]);
    }

    /// INSERT INTO `catalog`.main.items; `""` for the link's own.
    pub async fn insert(&mut self, link: Link, catalog: &str, rows: &RecordBatch) -> Result<(), String> {
        self.insert_with(link, &captured("insert", &[("catalog", catalog.into())]), &ipc(rows));
        self.reply(link).await.map(drop)
    }

    /// `COMMIT` or `ROLLBACK`.
    pub async fn end(&mut self, link: Link, verb: &str) -> Result<(), String> {
        self.control(link, verb);
        self.reply(link).await?;
        while self.recv().await.0.frame_type() != FT_LINK_END {}
        Ok(())
    }
}

pub fn ipc(rows: &RecordBatch) -> Vec<u8> {
    let mut writer = StreamWriter::try_new(Vec::new(), &rows.schema()).unwrap();
    writer.write(rows).unwrap();
    writer.into_inner().unwrap()
}

/// A stream frame's body: `[u32 header length][header][Arrow IPC]`.
pub fn payload(header: &str, arrow: &[u8]) -> Vec<u8> {
    let length = u32::try_from(header.len()).unwrap().to_le_bytes();
    [&length, header.as_bytes(), arrow].concat()
}

fn split(body: &[u8]) -> (&str, &[u8]) {
    let (length, rest) = body.split_at(4);
    let (header, arrow) = rest.split_at(u32::from_le_bytes(length.try_into().unwrap()) as usize);
    (std::str::from_utf8(header).unwrap(), arrow)
}
