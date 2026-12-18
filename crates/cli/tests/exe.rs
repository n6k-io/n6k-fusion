//! Starts the exe, and is its client. Serves files alone: Postgres has tests of its own.
#![cfg(unix)]

use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::{Receiver, channel};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use axum::http::StatusCode;
use axum::routing::{get, post};
use axum::{Form, Json, Router};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use datafusion::parquet::arrow::ArrowWriter;
use futures::{SinkExt, StreamExt};
use jsonwebtoken::jwk::Jwk;
use jsonwebtoken::{Algorithm, EncodingKey, Header, encode};
use n6k_fusion_core::database::Database;
use n6k_fusion_crossing::frame::{self, *};
use n6k_fusion_provider_n6k::{N6kDatabase, Remote, WebSocket};
use n6k_fusion_testing::client::Client;
use n6k_fusion_testing::memory::{batch, row, rows};
use n6k_fusion_testing::plans::all_of;
use n6k_fusion_testing::{run, serving};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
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

    async fn open(&self, token: &str, catalog: &str) -> Result<N6kDatabase, String> {
        let remote = Remote::new(WebSocket::new(&format!("n6k://{}", self.at)).unwrap(), token);
        N6kDatabase::open(&remote, catalog).await.map_err(|e| e.to_string())
    }

    /// The ids of `main.items`.
    async fn read(&self, token: &str, catalog: &str) -> Result<Vec<i64>, String> {
        let database: Arc<dyn Database> = Arc::new(self.open(token, catalog).await?);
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
        let names = |database: &N6kDatabase| database.tables().into_iter().map(|t| t.name).collect::<Vec<_>>();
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
        let database: Arc<dyn Database> = Arc::new(stays.open("", "up").await.unwrap());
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

/// An OIDC issuer of one key, named `one`. Its device sign-in is of the client `cli`, whom it tells to wait once, then
/// signs `ann` in.
async fn issuer() -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let mut public = Jwk::from_encoding_key(&key(include_bytes!("keys/issuer.pem")), Algorithm::ES256).unwrap();
    public.common.key_id = Some("one".to_owned());
    let keys = json!({ "keys": [public] });
    let found = json!({
        "issuer": url,
        "jwks_uri": format!("{url}/keys"),
        "authorization_endpoint": format!("{url}/authorize"),
        "device_authorization_endpoint": format!("{url}/device"),
        "token_endpoint": format!("{url}/token"),
        "grant_types_supported": ["authorization_code", "urn:ietf:params:oauth:grant-type:device_code"],
        "code_challenge_methods_supported": ["S256"],
        "claims_supported": ["sub", "tenant"],
    });
    let challenge: Arc<Mutex<Option<String>>> = Arc::default();
    let polled = Arc::new(Mutex::new(0));
    let refused = |error: &str| (StatusCode::BAD_REQUEST, Json(json!({ "error": error })));
    let device = {
        let (url, challenge) = (url.clone(), Arc::clone(&challenge));
        move |Form(asked): Form<Value>| async move {
            if asked["client_id"] != "cli" {
                return refused("invalid_client");
            }
            *challenge.lock().unwrap() = asked["code_challenge"].as_str().map(str::to_owned);
            let started = json!({
                "device_code": "dc",
                "user_code": "ABCD-EFGH",
                "verification_uri": format!("{url}/verify"),
                "interval": 0,
                "expires_in": 60,
            });
            (StatusCode::OK, Json(started))
        }
    };
    let token = {
        let url = url.clone();
        move |Form(asked): Form<Value>| async move {
            *polled.lock().unwrap() += 1;
            if *polled.lock().unwrap() == 1 {
                return refused("authorization_pending");
            }
            let verifier = asked["code_verifier"].as_str().unwrap_or_default();
            let expected = challenge.lock().unwrap().clone();
            if Some(URL_SAFE_NO_PAD.encode(Sha256::digest(verifier))) != expected {
                return refused("invalid_grant");
            }
            let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs();
            let claims = json!({
                "iss": url, "aud": ["us", "account"], "exp": now + 600, "sub": "ann", "tenant": "x", "n": 7,
                "roles": ["a"],
            });
            let header = Header { kid: Some("one".to_owned()), ..Header::new(Algorithm::ES256) };
            let signed = encode(&header, &claims, &key(include_bytes!("keys/issuer.pem"))).unwrap();
            (StatusCode::OK, Json(json!({ "access_token": signed, "token_type": "Bearer" })))
        }
    };
    let router = Router::new()
        .route("/.well-known/openid-configuration", get(move || async { Json(found) }))
        .route("/keys", get(move || async { Json(keys) }))
        .route("/device", post(device))
        .route("/token", post(token));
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
            ("expired", token(ours, "one", json!({ "exp": now - 600 }))),
            ("not yet", token(ours, "one", json!({ "nbf": now + 600 }))),
            ("for others", token(ours, "one", json!({ "aud": "them" }))),
            ("of another issuer", token(ours, "one", json!({ "iss": "http://them" }))),
            ("signed by another", token(other, "one", json!({}))),
            ("of an unknown key", token(ours, "two", json!({}))),
            ("no token", "ann".to_owned()),
            ("nothing", String::new()),
        ] {
            assert_eq!(exe.open(&refused, "lake").await.err().as_deref(), Some("unauthorized"), "{what}");
        }
        for tenant in [json!(null), json!(["x"])] {
            let without = exe.open(&token(ours, "one", json!({ "tenant": tenant })), "lake").await;
            let why = "no \"tenant\" that is text, a number or a boolean";
            assert!(without.err().unwrap().contains(why));
            assert!(exe.says("a client may not open lake").contains(why));
        }

        mcp(&exe, &ann).await;
    });
}

/// `oidc`, of `flags`: whether it was fine, what it printed, and what it said.
fn oidc_said(flags: &[&str]) -> (bool, String, String) {
    let done = Command::new(env!("CARGO_BIN_EXE_n6k-fusion")).arg("oidc").args(flags).output().unwrap();
    (done.status.success(), String::from_utf8(done.stdout).unwrap(), String::from_utf8(done.stderr).unwrap())
}

#[test]
fn oidc_tells_what_the_issuer_offers() {
    run(async {
        let issuer = issuer().await;
        let (fine, printed, said) = oidc_said(&["--oidc-issuer-url", &issuer]);
        assert!(fine, "{said}");
        let expected = format!(
            "Issuer\n  {issuer}\n\n\
             Sign-in a CLI can use\n\
             \x20 device    yes              prints a URL and code; sign in from any browser\n\
             \x20 browser   yes, with PKCE   opens a browser; needs the redirect http://127.0.0.1\n\n\
             Claims it names (an issuer may add claims it does not list)\n\
             \x20 sub  tenant\n\n\
             Client registration\n  none\n\n\
             Next\n\
             \x20 1. Register a public client with device sign-in (or the redirect http://127.0.0.1),\n\
             \x20    in the issuer's admin console.\n\
             \x20 2. Run again with --oidc-client-id <id>.\n"
        );
        assert_eq!(printed, expected);
        let (fine, _, said) = oidc_said(&["--oidc-issuer-url", &format!("{issuer}/")]);
        assert!(!fine && said.contains("is of the issuer"), "{said}");
        let (fine, _, said) = oidc_said(&["--oidc-issuer-url", "http://127.0.0.1:1"]);
        assert!(!fine && said.contains("http://127.0.0.1:1/.well-known/openid-configuration"), "{said}");
    });
}

#[test]
fn oidc_signs_in_and_tells_the_claims() {
    run(async {
        let issuer = issuer().await;
        let (fine, printed, said) = oidc_said(&["--oidc-issuer-url", &issuer, "--oidc-client-id", "cli"]);
        assert!(fine, "{said}");
        assert!(said.contains(&format!("Sign in at {issuer}/verify (code: ABCD-EFGH)")), "{said}");
        for line in [
            "Claims perms can use, as $name\n",
            "  n      = 7\n",
            "  sub    = ann\n",
            "  tenant = x\n",
            "Claims perms cannot use (not text, a number or a boolean)\n  aud  roles\n",
            "Audience (aud)\n  us  account\n",
            "  1. Run again with --oidc-audience <aud>",
        ] {
            assert!(printed.contains(line), "{line}\n{printed}");
        }
        let (fine, _, said) = oidc_said(&["--oidc-issuer-url", &issuer, "--oidc-client-id", "other"]);
        assert!(!fine && said.contains("invalid_client"), "{said}");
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
