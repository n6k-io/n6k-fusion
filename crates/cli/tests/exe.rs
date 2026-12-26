//! Starts the exe, and is its client. Serves files alone: Postgres has tests of its own.
#![cfg(unix)]

use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::{Receiver, channel};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use axum::routing::get;
use axum::{Json, Router};
use datafusion::parquet::arrow::ArrowWriter;
use futures::{SinkExt, StreamExt};
use jsonwebtoken::jwk::Jwk;
use jsonwebtoken::{Algorithm, EncodingKey, Header, encode};
use n6k_fusion_crossing::frame::{self, *};
use n6k_fusion_protocol::provider::Provider;
use n6k_fusion_provider_n6k::{N6kProvider, Remote, WebSocket};
use n6k_fusion_testing::client::Client;
use n6k_fusion_testing::memory::{batch, everything, row, rows};
use n6k_fusion_testing::plans::all_of;
use n6k_fusion_testing::{run, serving};
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};

const LAKE: &str = "lake: { files: { items: items.parquet, hidden: items.parquet } }";
const FILES: &str = "catalogs: { lake: { files: { items: items.parquet, hidden: items.parquet } } }";
const ALL: &str = "catalogs: { lake: { tables: { items: { select: true } } } }";
const MISDOCUMENTED: &str =
    "catalogs: { lake: { tables: { items: { select: true, columns: { id: key, nmae: who } } } } }";
const SOON: Duration = Duration::from_secs(15);

/// Where the exe finds what it serves: three rows, the first two of the category `x`.
struct Folder(TempDir);

impl Folder {
    fn new(connections: &str, perms: &str) -> Self {
        let folder = Self(TempDir::new().unwrap());
        let rows = batch(&[row(1, "ann", 1.0, "x"), row(2, "bob", 2.0, "x"), row(3, "cy", 3.0, "y")]);
        let file = File::create(folder.path().join("items.parquet")).unwrap();
        let mut writer = ArrowWriter::try_new(file, rows.schema(), None).unwrap();
        writer.write(&rows).unwrap();
        writer.close().unwrap();
        folder.write("connections.yml", connections);
        folder.write("perms.yml", perms);
        folder
    }

    fn path(&self) -> &Path {
        self.0.path()
    }

    fn write(&self, name: &str, text: &str) {
        std::fs::write(self.path().join(name), text).unwrap();
    }

    fn command(&self, flags: &[&str]) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_n6k-fusion"));
        command.arg("--connections").arg(self.path().join("connections.yml"));
        command.arg("--perms").arg(self.path().join("perms.yml")).args(flags);
        command.env_remove("PORT").stderr(Stdio::piped());
        command
    }

    fn start(&self, flags: &[&str]) -> Exe {
        self.start_at("127.0.0.1:0", flags)
    }

    fn start_at(&self, addr: &str, flags: &[&str]) -> Exe {
        let mut child = self.command(flags).args(["--addr", addr]).spawn().unwrap();
        let stderr = child.stderr.take().unwrap();
        let (sender, log) = channel();
        std::thread::spawn(move || {
            for line in BufReader::new(stderr).lines().map_while(Result::ok) {
                let _ = sender.send(line);
            }
        });
        let mut exe = Exe { child, log: Mutex::new(log), said: String::new(), at: String::new() };
        let line = exe.says("listening on ");
        exe.at = line.rsplit(' ').next().unwrap().to_owned();
        exe
    }

    /// Of one that ends by itself: whether it was fine, and what it said.
    fn ended(&self, flags: &[&str]) -> (bool, String) {
        let mut child = self.command(flags).args(["--addr", "127.0.0.1:0"]).spawn().unwrap();
        let until = Instant::now() + SOON;
        while child.try_wait().unwrap().is_none() && Instant::now() < until {
            std::thread::sleep(Duration::from_millis(20));
        }
        let goes_on = child.try_wait().unwrap().is_none();
        let _ = child.kill();
        let done = child.wait_with_output().unwrap();
        let said = String::from_utf8(done.stderr).unwrap();
        assert!(!goes_on, "it goes on:\n{said}");
        (done.status.success(), said)
    }

    fn checked(&self, flags: &[&str]) -> (bool, String) {
        let done = self.command(flags).arg("--check").output().unwrap();
        (done.status.success(), String::from_utf8(done.stderr).unwrap())
    }
}

struct Exe {
    child: Child,
    log: Mutex<Receiver<String>>,
    said: String,
    at: String,
}

impl Drop for Exe {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Exe {
    fn says(&mut self, what: &str) -> String {
        let until = Instant::now() + SOON;
        loop {
            let left = until.saturating_duration_since(Instant::now());
            let line = self
                .log
                .get_mut()
                .unwrap()
                .recv_timeout(left)
                .unwrap_or_else(|_| panic!("no {what:?} in:\n{}", self.said));
            self.said.push_str(&line);
            self.said.push('\n');
            if line.contains(what) {
                return line;
            }
        }
    }

    fn signal(&self, name: &str) {
        assert!(Command::new("kill").args([name, &self.child.id().to_string()]).status().unwrap().success());
    }

    /// All of what the server grants.
    async fn open(&self, token: &str, catalog: &str) -> Result<N6kProvider, String> {
        let remote = Remote::new(WebSocket::new(&format!("n6k://{}", self.at)).unwrap(), token);
        let provider = N6kProvider::open(&remote, catalog).await.map_err(|e| e.to_string())?;
        assert_eq!(provider.set_grants(everything()).await.unwrap(), []);
        Ok(provider)
    }

    /// The ids of `main.items`.
    async fn read(&self, token: &str, catalog: &str) -> Result<Vec<i64>, String> {
        let database: Arc<dyn Provider> = Arc::new(self.open(token, catalog).await?);
        let mut client = Client::new(&serving([("it", database)]), &["it"]).await;
        let read = client.alone(1, &all_of(&["main", "items"])).await?;
        let mut ids: Vec<i64> = rows(&read).into_iter().map(|row| row.0).collect();
        ids.sort_unstable();
        Ok(ids)
    }
}

type Raw = WebSocketStream<MaybeTlsStream<TcpStream>>;

async fn raw(exe: &Exe, token: &str) -> Raw {
    let (mut socket, _) = connect_async(format!("ws://{}/ws", exe.at)).await.unwrap();
    let hello = vec![
        ("t", FT_HELLO.into()),
        ("protocol_version", PROTOCOL_VERSION.into()),
        ("token", token.into()),
        ("capabilities", strings(&["crossing", "mcp"])),
    ];
    socket.send(Message::Binary(frame::encode(hello, &[]).into())).await.unwrap();
    socket
}

async fn heard(socket: &mut Raw) -> frame::Header {
    match next(socket).await {
        Message::Binary(raw) => decode(&raw).unwrap().0,
        other => panic!("not a frame: {other:?}"),
    }
}

async fn next(socket: &mut Raw) -> Message {
    loop {
        let message = tokio::time::timeout(SOON, socket.next()).await.unwrap().unwrap().unwrap();
        if !message.is_ping() {
            return message;
        }
    }
}

#[test]
fn serves_what_is_granted() {
    let perms = "catalogs: { lake: { tables: { items: { select: \"cat = 'x'\" } } } }";
    let folder = Folder::new(FILES, perms);
    let exe = folder.start(&["--api-key", "s3cret"]);
    run(async {
        assert_eq!(exe.read("s3cret", "lake").await, Ok(vec![1, 2]));
        let names = |database: &N6kProvider| database.tables().into_iter().map(|t| t.name).collect::<Vec<_>>();
        assert_eq!(names(&exe.open("s3cret", "lake").await.unwrap()), ["items"]);
        assert!(exe.open("s3cret", "pond").await.is_err());
        for token in ["", "wr0ng"] {
            assert_eq!(exe.open(token, "lake").await.err().as_deref(), Some("unauthorized"));
        }
        let get = |path: &str| reqwest::get(format!("http://{}{path}", exe.at));
        assert_eq!(get("/healthz").await.unwrap().text().await.unwrap(), "ok\n");
        let mode: Value = get("/.well-known/n6k-auth").await.unwrap().json().await.unwrap();
        assert_eq!(mode, json!({ "mode": "api_key" }));
    });
    let Exe { said, .. } = &exe;
    assert!(!said.contains("wr0ng") && !said.contains("s3cret"), "{said}");
}

#[test]
fn does_not_start_unless_all_of_it_opens() {
    let free = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
    let connections =
        format!("catalogs: {{ {LAKE}, up: {{ n6k: 'n6k://{free}' }}, bad: {{ files: {{ t: gone.parquet }} }} }}");
    let all = "{ tables: { '*': { select: true } } }";
    let folder = Folder::new(&connections, &format!("catalogs: {{ lake: {all}, up: {all}, bad: {all} }}"));
    let (fine, said) = folder.ended(&["--no-auth"]);
    assert!(!fine && said.contains("up: ") && said.contains("bad: ") && said.contains("gone.parquet"), "{said}");
    assert!(!said.contains("listening on"), "{said}");

    let (fine, said) = Folder::new(FILES, MISDOCUMENTED).ended(&["--no-auth"]);
    assert!(!fine && said.contains("lake: items has no column \"nmae\" to document"), "{said}");

    let folder = Folder::new(FILES, ALL);
    let (fine, said) = folder.ended(&["--oidc-issuer-url", &format!("http://{free}"), "--oidc-audience", "us"]);
    assert!(!fine && said.contains("the issuer's keys could not be read"), "{said}");
}

#[test]
fn upstream_that_is_down_or_refuses() {
    let upstream = Folder::new(FILES, ALL);
    let mut first = upstream.start(&["--no-auth"]);
    let at = first.at.clone();
    let up = |more: &str| format!("catalogs: {{ up: {{ n6k: {{ url: 'n6k://{at}', catalog: lake }}{more} }} }}");
    let perms = "catalogs: { up: { tables: { '*': { select: true } } } }";
    let (stays, stops) = (Folder::new(&up(""), perms), Folder::new(&up(", max_downtime: 2s"), perms));
    let (mut stays, mut stops) = (stays.start(&["--no-auth"]), stops.start(&["--no-auth"]));
    let items = all_of(&["main", "items"]);
    run(async {
        let database: Arc<dyn Provider> = Arc::new(stays.open("", "up").await.unwrap());
        let mut client = Client::new(&serving([("it", database)]), &["it"]).await;
        assert!(client.alone(1, &items).await.is_ok());

        drop(first);
        upstream.write("connections.yml", "catalogs: { pond: { files: { items: items.parquet } } }");
        upstream.write("perms.yml", "catalogs: { pond: { tables: { items: { select: true } } } }");
        first = upstream.start_at(&at, &["--no-auth"]);
        let expected = "\"up\" is unavailable: its remote n6k server says: this server has no database named lake";
        let until = Instant::now() + SOON;
        loop {
            let error = client.alone(1, &items).await.unwrap_err();
            if error.contains(expected) {
                break;
            }
            assert!(Instant::now() < until, "{error}");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert_eq!(stays.open("", "up").await.unwrap().tables().len(), 1);

        drop(first);
        upstream.write("connections.yml", FILES);
        upstream.write("perms.yml", ALL);
        first = upstream.start_at(&at, &["--no-auth"]);
        stays.says("is available again");
        assert!(client.alone(1, &items).await.is_ok());

        drop(first);
        stays.says("is unavailable, and will be tried again");
        let error = client.alone(1, &items).await.unwrap_err();
        assert!(error.contains("\"up\" is unavailable: its remote n6k server cannot be reached ("), "{error}");
        assert!(!error.contains(&at), "{error}");
    });
    let said = stops.says("up has been down for longer than its max_downtime of 2s");
    assert!(said.contains("ERROR"), "{said}");
    assert!(!stops.child.wait().unwrap().success());
    assert!(stays.child.try_wait().unwrap().is_none());
}

#[test]
fn catalogs_of_one_source_are_served() {
    let upstream = Folder::new(FILES, ALL);
    let first = upstream.start(&["--no-auth"]);
    let connections =
        format!("sources: {{ up: {{ n6k: 'n6k://{}' }} }}\ncatalogs: {{ a: up.lake, b: up.lake }}", first.at);
    let all = "{ tables: { '*': { select: true } } }";
    let folder = Folder::new(&connections, &format!("catalogs: {{ a: {all}, b: {all} }}"));
    let exe = folder.start(&["--no-auth"]);
    run(async {
        for name in ["a", "b"] {
            assert_eq!(exe.open("", name).await.unwrap().tables().len(), 1, "{name}");
        }
    });
    drop(first);
}

#[test]
fn catalogs_of_one_duckdb_are_served_and_written() {
    let boot = "CREATE TABLE main.items (id BIGINT PRIMARY KEY, name VARCHAR, price DOUBLE, cat VARCHAR);
                INSERT INTO main.items VALUES (1, 'a', 1, 'x'), (2, 'b', 2, 'y');
                ATTACH ':memory:' AS other;
                CREATE TABLE other.main.items (id BIGINT PRIMARY KEY, name VARCHAR, price DOUBLE, cat VARCHAR);
                INSERT INTO other.main.items VALUES (7, 'c', 3, 'x');";
    let connections = "sources: { lake: { duckdb: { sql: boot.sql } } }\ncatalogs: { a: lake, b: lake.other }";
    let all = "{ tables: { '*': { select: true, insert: true } } }";
    let folder = Folder::new(connections, &format!("catalogs: {{ a: {all}, b: {all} }}"));
    folder.write("boot.sql", boot);
    let exe = folder.start(&["--no-auth"]);
    run(async {
        assert_eq!(exe.read("", "a").await, Ok(vec![1, 2]));
        assert_eq!(exe.read("", "b").await, Ok(vec![7]));
        let database: Arc<dyn Provider> = Arc::new(exe.open("", "b").await.unwrap());
        let mut client = Client::new(&serving([("it", database)]), &["it"]).await;
        let link = client.link(1, None);
        client.insert(link, "", &batch(&[row(8, "d", 4.0, "y")])).await.unwrap();
        client.end(link, "COMMIT").await.unwrap();
        assert_eq!(exe.read("", "b").await, Ok(vec![7, 8]));
        assert_eq!(exe.read("", "a").await, Ok(vec![1, 2]));
    });
}

#[test]
fn stops_when_told_to() {
    let folder = Folder::new(FILES, ALL);
    let mut exe = folder.start(&["--no-auth"]);
    run(async {
        let mut socket = raw(&exe, "").await;
        assert_eq!(heard(&mut socket).await.frame_type(), FT_HELLO_ACK);
        exe.signal("-TERM");
        match next(&mut socket).await {
            Message::Close(Some(close)) => assert_eq!(u16::from(close.code), 1001),
            other => panic!("not closed: {other:?}"),
        }
        drop(socket);
    });
    let until = Instant::now() + Duration::from_secs(5);
    while exe.child.try_wait().unwrap().is_none() {
        assert!(Instant::now() < until, "it goes on");
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(exe.child.wait().unwrap().success());
}

#[test]
fn checks() {
    let check = |connections: &str, perms: &str, flags: &[&str]| Folder::new(connections, perms).checked(flags);
    let (fine, said) = check(FILES, ALL, &["--no-auth"]);
    assert!(fine, "{said}");
    let tenant = "catalogs: { lake: { tables: { items: { select: cat = $tenant } } } }";
    for (connections, perms, flags, why) in [
        (FILES, ALL, &[][..], "give one of --api-key, --oidc-issuer-url or --no-auth"),
        (FILES, ALL, &["--no-auth", "--api-key", "k"], "give one of --api-key, --oidc-issuer-url or --no-auth"),
        (FILES, ALL, &["--oidc-issuer-url", "http://x"], "--oidc-issuer-url needs --oidc-audience"),
        (FILES, ALL, &["--api-key", "k", "--oidc-audience", "us"], "--oidc-audience needs --oidc-issuer-url"),
        (FILES, ALL, &["--no-auth", "--oidc-client-id", "c"], "--oidc-client-id needs --oidc-issuer-url"),
        (FILES, ALL, &["--no-auth", "--allow-origin", ""], "--allow-origin is empty"),
        (FILES, ALL, &["--no-auth", "--allow-origin", "http://x,"], "--allow-origin is empty"),
        (FILES, MISDOCUMENTED, &["--no-auth"], "lake: items has no column \"nmae\" to document"),
        (
            FILES,
            "catalogs: { lake: { tables: { items: { selct: true } } } }",
            &["--no-auth"],
            "\"selct\" is not one of",
        ),
        (FILES, "catalogs: { lake: { tables: { gone: { select: true } } } }", &["--no-auth"], "no such table to grant"),
        (
            FILES,
            "catalogs: { lake: { tables: { 'main.\"items\"': { select: true } } } }",
            &["--no-auth"],
            "no such table to grant; grants name tables without SQL quotes: write \"main.items\"",
        ),
        ("catalogs: { lake: { files: { items: '${N6K_GONE}' } } }", ALL, &["--no-auth"], "N6K_GONE is not set"),
        ("catalogs: { lake: { files: { items: gone.parquet } } }", ALL, &["--no-auth"], "gone.parquet"),
        (FILES, ALL, &["--oidc-issuer-url", "http://127.0.0.1:1", "--oidc-audience", "us"], "the issuer's keys"),
        (
            FILES,
            "catalogs: { lake: { tables: { items: { select: false } } } }",
            &["--no-auth"],
            "nothing of it is granted",
        ),
        (FILES, tenant, &["--api-key", "k"], "only clients that sign in by OIDC have values"),
    ] {
        let (fine, said) = check(connections, perms, flags);
        assert!(!fine && said.contains(why), "{said}");
    }
}

#[test]
fn checks_every_problem_of_both_files() {
    let connections = "catalogs: { lake: { files: { items: { sheet: S } } }, more: { n6k: 'n6k://h', nope: 1 } }";
    let perms = "catalogs: { lake: { tables: { items: { selct: true } } } }";
    let (fine, said) = Folder::new(connections, perms).checked(&["--no-auth"]);
    assert!(!fine);
    for why in [
        "connections.yml: catalogs.lake.files.items.path is missing",
        "connections.yml: catalogs.more: \"nope\" is not one of n6k, max_downtime",
        "perms.yml: catalogs.lake.tables.items: \"selct\" is not one of",
    ] {
        assert!(said.contains(why), "{why}\n{said}");
    }
}

#[test]
fn schema() {
    for (which, embedded) in
        [("connections", include_str!("../schema/connections.json")), ("perms", include_str!("../schema/perms.json"))]
    {
        let done = Command::new(env!("CARGO_BIN_EXE_n6k-fusion")).args(["schema", which]).output().unwrap();
        assert!(done.status.success());
        let printed: Value = serde_json::from_slice(&done.stdout).unwrap();
        assert_eq!(printed, serde_json::from_str::<Value>(embedded).unwrap(), "{which}");
    }
}

#[test]
fn inspects() {
    let connections = "catalogs: { lake: { files: { items: items.parquet } }, gone: { files: { t: gone.parquet } } }";
    let folder = Folder::new(connections, ALL);
    let done = Command::new(env!("CARGO_BIN_EXE_n6k-fusion"))
        .arg("inspect")
        .arg("--connections")
        .arg(folder.path().join("connections.yml"))
        .output()
        .unwrap();
    let (printed, said) = (String::from_utf8(done.stdout).unwrap(), String::from_utf8(done.stderr).unwrap());
    assert!(!done.status.success());
    assert!(said.contains("gone: ") && said.contains("gone.parquet"), "{said}");
    assert!(printed.starts_with("lake\n  main.items\n"), "{printed}");
    for column in ["    id BIGINT\n", "    name VARCHAR\n", "    price DOUBLE\n", "    cat VARCHAR\n"] {
        assert!(printed.contains(column), "{column}{printed}");
    }
}

fn key(pem: &[u8]) -> EncodingKey {
    EncodingKey::from_ec_pem(pem).unwrap()
}

/// An OIDC issuer of one key, named `one`.
async fn issuer() -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let mut public = Jwk::from_encoding_key(&key(include_bytes!("keys/issuer.pem")), Algorithm::ES256).unwrap();
    public.common.key_id = Some("one".to_owned());
    let keys = json!({ "keys": [public] });
    let found = json!({ "issuer": url, "jwks_uri": format!("{url}/keys") });
    let router = Router::new()
        .route("/.well-known/openid-configuration", get(move || async { Json(found) }))
        .route("/keys", get(move || async { Json(keys) }));
    tokio::spawn(async move { axum::serve(listener, router).await });
    url
}

#[test]
fn oidc() {
    let perms = "
catalogs:
  lake:
    description: Things
    prompts: { of: { args: { who: { required: true } }, template: 'Things of {{ who }}' } }
    tables: { items: { select: cat = $tenant, description: One thing } }";
    run(async {
        let issuer = issuer().await;
        let folder = Folder::new(FILES, perms);
        let mut exe = folder.start(&["--oidc-issuer-url", &issuer, "--oidc-audience", "us"]);
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs();
        let token = |pem: &[u8], kid: &str, changes: Value| {
            let mut claims = json!({ "iss": issuer, "aud": "us", "exp": now + 600, "sub": "ann", "tenant": "x" });
            for (name, value) in changes.as_object().unwrap() {
                claims[name] = value.clone();
            }
            let header = Header { kid: Some(kid.to_owned()), ..Header::new(Algorithm::ES256) };
            encode(&header, &claims, &key(pem)).unwrap()
        };
        let (ours, other) = (&include_bytes!("keys/issuer.pem")[..], &include_bytes!("keys/other.pem")[..]);
        let ann = token(ours, "one", json!({}));
        assert_eq!(exe.read(&ann, "lake").await, Ok(vec![1, 2]));
        assert_eq!(exe.read(&token(ours, "one", json!({ "tenant": "y" })), "lake").await, Ok(vec![3]));
        for (what, refused) in [
            ("ExpiredSignature", token(ours, "one", json!({ "exp": now - 600 }))),
            ("ImmatureSignature", token(ours, "one", json!({ "nbf": now + 600 }))),
            ("InvalidAudience", token(ours, "one", json!({ "aud": "them" }))),
            ("InvalidIssuer", token(ours, "one", json!({ "iss": "http://them" }))),
            ("InvalidSignature", token(other, "one", json!({}))),
            ("the issuer has no key \"two\"", token(ours, "two", json!({}))),
            ("its header cannot be read", "ann".to_owned()),
        ] {
            assert_eq!(exe.open(&refused, "lake").await.err().as_deref(), Some("unauthorized"), "{what}");
            let logged = exe.says("refused: unauthorized");
            assert!(logged.contains(&format!("refused: unauthorized: {what}")), "{logged}");
        }
        assert_eq!(exe.open("", "lake").await.err().as_deref(), Some("unauthorized"), "nothing");
        for tenant in [json!(null), json!(["x"])] {
            let without = exe.open(&token(ours, "one", json!({ "tenant": tenant })), "lake").await;
            let told = without.err().unwrap();
            assert!(
                told.ends_with(
                    "select needs a \"tenant\" in the connection's context that is text, a number or a boolean"
                ),
                "{told}"
            );
            assert!(!told.contains("$tenant"), "{told}");
            let logged = exe.says("a client may not open lake");
            assert!(
                logged.contains("filter \"cat = $tenant\": the connection's context has no \"tenant\""),
                "{logged}"
            );
        }

        mcp(&exe, &ann).await;
    });
}

async fn mcp(exe: &Exe, token: &str) {
    let mut socket = raw(exe, token).await;
    while heard(&mut socket).await.frame_type() != FT_HELLO_ACK {}
    let mut ask = async |id: u64, method: &str, params: Value| -> Value {
        let request = json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params });
        socket.send(Message::text(request.to_string())).await.unwrap();
        let Message::Text(answer) = next(&mut socket).await else { panic!("not text") };
        if method == "initialize" {
            let done = json!({ "jsonrpc": "2.0", "method": "notifications/initialized" });
            socket.send(Message::text(done.to_string())).await.unwrap();
        }
        let answer: Value = serde_json::from_str(&answer).unwrap();
        assert_eq!(answer["id"], id);
        answer
    };
    let client = json!({ "name": "test", "version": "1" });
    let start = json!({ "protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": client });
    assert_eq!(ask(1, "initialize", start).await["result"]["serverInfo"]["name"], "n6k-fusion");
    let answer = ask(2, "tools/call", json!({ "name": "whoami", "arguments": {} })).await;
    let who: Value = serde_json::from_str(answer["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!((&who["auth"], &who["claims"]["sub"]), (&json!("oidc"), &json!("ann")));
    let answer = ask(3, "resources/read", json!({ "uri": "n6k://docs/lake" })).await;
    assert_eq!(answer["result"]["contents"][0]["text"], "# lake\n\nThings\n\n## items\n\nOne thing\n");
    assert_eq!(ask(4, "resources/list", json!({})).await["result"]["resources"].as_array().unwrap().len(), 3);
    let answer = ask(5, "prompts/get", json!({ "name": "lake_of", "arguments": { "who": "ann" } })).await;
    assert_eq!(answer["result"]["messages"][0]["content"]["text"], "Things of ann");
    assert!(ask(6, "prompts/get", json!({ "name": "lake_of" })).await["error"].is_object());
}

const BOOT: &str = "CREATE TABLE main.items (id BIGINT PRIMARY KEY, name VARCHAR, price DOUBLE, cat VARCHAR);
                    INSERT INTO main.items VALUES (1, 'a', 1, 'x'), (2, 'b', 2, 'y');";

fn duckdb_folder() -> Folder {
    let connections = "sources: { lake: { duckdb: { sql: boot.sql } } }\ncatalogs: { a: lake }";
    let folder = Folder::new(connections, "catalogs: { a: { tables: { '*': { select: true, insert: true } } } }");
    folder.write("boot.sql", BOOT);
    folder
}

/// The `--pg-addr` it serves at.
fn pg_at(exe: &mut Exe) -> String {
    exe.says("pg wire on ").rsplit(' ').next().unwrap().to_owned()
}

async fn pg(at: &str, password: &str) -> Result<tokio_postgres::Client, tokio_postgres::Error> {
    let (host, port) = at.rsplit_once(':').unwrap();
    let config = format!("host={host} port={port} user=ann dbname=n6k password='{password}'");
    let (client, connection) = tokio_postgres::connect(&config, tokio_postgres::NoTls).await?;
    tokio::spawn(connection);
    Ok(client)
}

/// Rows as text, and each statement's command tag count.
fn said(messages: &[tokio_postgres::SimpleQueryMessage]) -> Vec<String> {
    messages
        .iter()
        .filter_map(|message| match message {
            tokio_postgres::SimpleQueryMessage::Row(row) => {
                Some((0..row.len()).map(|i| row.get(i).unwrap_or("NULL")).collect::<Vec<_>>().join(","))
            }
            tokio_postgres::SimpleQueryMessage::CommandComplete(count) => Some(format!("#{count}")),
            _ => None,
        })
        .collect()
}

async fn ids(client: &tokio_postgres::Client) -> Vec<String> {
    said(&client.simple_query("SELECT id FROM a.main.items ORDER BY id").await.unwrap())
}

#[test]
fn pg_wire_runs_simple_queries() {
    let folder = duckdb_folder();
    let mut exe = folder.start(&["--no-auth", "--pg-addr", "127.0.0.1:0"]);
    let at = pg_at(&mut exe);
    run(async {
        let client = pg(&at, "").await.unwrap();
        let sql = "SELECT id, name FROM a.main.items ORDER BY id; INSERT INTO a.main.items VALUES (3, 'c', 3, 'x')";
        assert_eq!(said(&client.simple_query(sql).await.unwrap()), ["1,a", "2,b", "#2", "#1"]);
        let month = "date_trunc('month', CAST('2024-01-30' AS TIMESTAMP))";
        let sql = format!(
            "SELECT CAST({month} AS DATE), sqrt(price + 3), strftime({month}, '%Y/%m') FROM a.main.items WHERE id = 1"
        );
        assert_eq!(said(&client.simple_query(&sql).await.unwrap()), ["2024-01-01,2.0,2024/01", "#1"]);
        // Outside BEGIN, each query is a transaction of its own.
        assert_eq!(ids(&pg(&at, "").await.unwrap()).await, ["1", "2", "3", "#3"]);

        client.simple_query("BEGIN; INSERT INTO a.main.items VALUES (4, 'd', 4, 'x')").await.unwrap();
        client.simple_query("ROLLBACK").await.unwrap();
        assert_eq!(ids(&client).await, ["1", "2", "3", "#3"]);

        let failed =
            client.simple_query("INSERT INTO a.main.items VALUES (5, 'e', 5, 'x'); SELECT * FROM a.main.nothing");
        let error = failed.await.unwrap_err();
        assert!(error.as_db_error().is_some(), "{error}");
        // The query's transaction was rolled back, and the next begins anew.
        assert_eq!(ids(&client).await, ["1", "2", "3", "#3"]);

        client.simple_query("BEGIN").await.unwrap();
        assert!(client.simple_query("SELECT * FROM a.main.nothing").await.is_err());
        let aborted = client.simple_query("SELECT 1").await.unwrap_err();
        assert!(format!("{aborted:?}").contains("rolled back"), "{aborted:?}");
        client.simple_query("ROLLBACK").await.unwrap();
        assert_eq!(said(&client.simple_query("SELECT 1").await.unwrap()), ["1", "#1"]);
    });
}

#[test]
fn pg_wire_takes_the_api_key_as_password() {
    let folder = duckdb_folder();
    let mut exe = folder.start(&["--api-key", "s3cret", "--pg-addr", "127.0.0.1:0"]);
    let at = pg_at(&mut exe);
    run(async {
        assert!(pg(&at, "wrong").await.is_err());
        assert_eq!(ids(&pg(&at, "s3cret").await.unwrap()).await, ["1", "2", "#2"]);
    });
}

/// The type oid of each column `sql` gives, and its rows as text.
async fn described(at: &str, sql: &str) -> (Vec<u32>, Vec<Vec<Option<String>>>) {
    use tokio::io::AsyncWriteExt;
    let mut stream = TcpStream::connect(at).await.unwrap();
    let mut startup = 196_608u32.to_be_bytes().to_vec();
    startup.extend(b"user\0ann\0database\0n6k\0\0");
    let mut sent = ((startup.len() + 4) as u32).to_be_bytes().to_vec();
    sent.extend(startup);
    stream.write_all(&sent).await.unwrap();
    while message(&mut stream).await.0 != b'Z' {}
    let mut query = vec![b'Q'];
    query.extend(((sql.len() + 5) as u32).to_be_bytes());
    query.extend(sql.as_bytes());
    query.push(0);
    stream.write_all(&query).await.unwrap();
    let (mut oids, mut rows) = (Vec::new(), Vec::new());
    loop {
        match message(&mut stream).await {
            (b'T', body) => {
                let mut at = 2;
                for _ in 0..u16::from_be_bytes([body[0], body[1]]) {
                    at += body[at..].iter().position(|&b| b == 0).unwrap() + 1 + 6;
                    oids.push(u32::from_be_bytes(body[at..at + 4].try_into().unwrap()));
                    at += 12;
                }
            }
            (b'D', body) => {
                let mut at = 2;
                let mut row = Vec::new();
                for _ in 0..u16::from_be_bytes([body[0], body[1]]) {
                    let length = i32::from_be_bytes(body[at..at + 4].try_into().unwrap());
                    at += 4;
                    row.push((length >= 0).then(|| {
                        let text = String::from_utf8(body[at..at + length as usize].to_vec()).unwrap();
                        at += length as usize;
                        text
                    }));
                }
                rows.push(row);
            }
            (b'E', body) => panic!("{}", String::from_utf8_lossy(&body)),
            (b'Z', _) => return (oids, rows),
            _ => {}
        }
    }
}

#[test]
fn pg_wire_says_each_type_as_postgres_does() {
    let connections = "sources: { lake: { duckdb: { sql: boot.sql } } }\ncatalogs: { a: lake }";
    let folder = Folder::new(connections, "catalogs: { a: { tables: { '*': { select: true } } } }");
    folder.write(
        "boot.sql",
        "CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy');
         CREATE TABLE main.things (id UUID, mood mood);
         INSERT INTO main.things VALUES ('a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', 'happy');",
    );
    let mut exe = folder.start(&["--no-auth", "--pg-addr", "127.0.0.1:0"]);
    let at = pg_at(&mut exe);
    run(async {
        let (oids, rows) = described(&at, "SELECT id, mood FROM a.main.things").await;
        assert_eq!(rows, [[Some("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11".to_owned()), Some("happy".to_owned())]]);
        assert_eq!(oids, [2950, 25]);
    });
}

/// A pg wire message: its type, and what follows its length.
async fn message(stream: &mut TcpStream) -> (u8, Vec<u8>) {
    use tokio::io::AsyncReadExt;
    let kind = stream.read_u8().await.unwrap();
    let length = stream.read_u32().await.unwrap() as usize;
    let mut body = vec![0; length - 4];
    stream.read_exact(&mut body).await.unwrap();
    (kind, body)
}

/// Signs in by OAUTHBEARER with `token`; then, if it may, how many rows `sql` gives.
async fn bearer(at: &str, token: &str, sql: &str) -> Result<usize, String> {
    use tokio::io::AsyncWriteExt;
    let mut stream = TcpStream::connect(at).await.unwrap();
    let mut startup = 196_608u32.to_be_bytes().to_vec();
    startup.extend(b"user\0ann\0database\0n6k\0\0");
    let mut sent = ((startup.len() + 4) as u32).to_be_bytes().to_vec();
    sent.extend(startup);
    stream.write_all(&sent).await.unwrap();
    let (kind, body) = message(&mut stream).await;
    assert_eq!((kind, &body[..4]), (b'R', &10u32.to_be_bytes()[..]), "AuthenticationSASL");
    assert!(String::from_utf8_lossy(&body).contains("OAUTHBEARER"));
    let initial = format!("n,,\x01auth=Bearer {token}\x01\x01");
    let mut response = b"OAUTHBEARER\0".to_vec();
    response.extend((initial.len() as u32).to_be_bytes());
    response.extend(initial.as_bytes());
    let mut sent = vec![b'p'];
    sent.extend(((response.len() + 4) as u32).to_be_bytes());
    sent.extend(response);
    stream.write_all(&sent).await.unwrap();
    loop {
        match message(&mut stream).await {
            (b'E', body) => return Err(String::from_utf8_lossy(&body).into_owned()),
            (b'Z', _) => break,
            _ => {}
        }
    }
    let mut query = vec![b'Q'];
    query.extend(((sql.len() + 5) as u32).to_be_bytes());
    query.extend(sql.as_bytes());
    query.push(0);
    stream.write_all(&query).await.unwrap();
    let mut rows = 0;
    loop {
        match message(&mut stream).await {
            (b'D', _) => rows += 1,
            (b'E', body) => return Err(String::from_utf8_lossy(&body).into_owned()),
            (b'Z', _) => return Ok(rows),
            _ => {}
        }
    }
}

#[test]
fn pg_wire_takes_an_oidc_token_by_oauthbearer() {
    let perms = "catalogs: { lake: { tables: { items: { select: cat = $tenant } } } }";
    run(async {
        let issuer = issuer().await;
        let folder = Folder::new(FILES, perms);
        let mut exe =
            folder.start(&["--oidc-issuer-url", &issuer, "--oidc-audience", "us", "--pg-addr", "127.0.0.1:0"]);
        let at = pg_at(&mut exe);
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs();
        let claims = json!({ "iss": issuer, "aud": "us", "exp": now + 600, "sub": "ann", "tenant": "x" });
        let header = Header { kid: Some("one".to_owned()), ..Header::new(Algorithm::ES256) };
        let token = encode(&header, &claims, &key(include_bytes!("keys/issuer.pem"))).unwrap();
        assert_eq!(bearer(&at, &token, "SELECT id FROM lake.main.items").await, Ok(2));
        let other = encode(&header, &claims, &key(include_bytes!("keys/other.pem"))).unwrap();
        assert!(bearer(&at, &other, "SELECT 1").await.is_err());
    });
}

fn psql_print(server: &str) -> (bool, String) {
    let done = Command::new(env!("CARGO_BIN_EXE_n6k-fusion"))
        .args(["psql", "--server", server, "--print"])
        .env_remove("N6K_FUSION_API_KEY")
        .output()
        .unwrap();
    let said = if done.status.success() { done.stdout } else { done.stderr };
    (done.status.success(), String::from_utf8(said).unwrap())
}

#[test]
fn psql_prints_how_to_connect() {
    let folder = duckdb_folder();
    let mut exe = folder.start(&["--no-auth", "--pg-addr", "127.0.0.1:0"]);
    let port = pg_at(&mut exe).rsplit(':').next().unwrap().to_owned();
    assert_eq!(psql_print(&exe.at), (true, format!("host=127.0.0.1 port={port} dbname=n6k\n")));

    let without = folder.start(&["--no-auth"]);
    let (fine, said) = psql_print(&without.at);
    assert!(!fine && said.contains("--pg-addr"), "{said}");

    run(async {
        let issuer = issuer().await;
        let flags = ["--oidc-issuer-url", &issuer, "--oidc-audience", "us", "--oidc-client-id", "cli"];
        let mut exe = folder.start(&[&flags[..], &["--pg-addr", "127.0.0.1:0"]].concat());
        let port = pg_at(&mut exe).rsplit(':').next().unwrap().to_owned();
        let told = format!("host=127.0.0.1 port={port} dbname=n6k oauth_issuer={issuer} oauth_client_id=cli\n");
        assert_eq!(tokio::task::spawn_blocking(move || psql_print(&exe.at)).await.unwrap(), (true, told));
    });
}
