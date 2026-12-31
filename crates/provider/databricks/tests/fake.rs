//! Against a server here that answers as Databricks does.

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Once};
use std::time::Duration;

use arrow::array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow::ipc::writer::StreamWriter;
use axum::Router;
use axum::body::Bytes;
use axum::extract::{Request, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use futures::TryStreamExt;
use n6k_fusion_common::net::BlockNetworks;
use n6k_fusion_common::probe::{Failed, Failure};
use n6k_fusion_protocol::provider::{Context, Error, ErrorKind, GrantSpec, Provider};
use n6k_fusion_protocol::substrait::proto::Plan;
use n6k_fusion_provider_databricks::{Auth, DatabricksProvider, Settings, Workspace, probe};
use n6k_fusion_testing::plans::{Functions, cast, field, literal, nullable_type, select};
use n6k_fusion_testing::run;
use n6k_fusion_testing::suite::plan;
use serde_json::{Value, json};

const TOKEN: &str = "SECRET-access";
const REFRESH: &str = "SECRET-refresh";
const CLIENT: &str = "SECRET-client";
const LINK: &str = "SECRET-link";
/// What a hidden row holds, as an error tells of it.
const HIDDEN: &str = "SECRET-row";

#[derive(Clone)]
enum Said {
    /// The ids of each chunk.
    Ids(Vec<Vec<i64>>),
    Truncated,
    Failed(&'static str, &'static str),
    /// After it was once said to be this.
    Then(&'static str, Box<Said>),
    Runs,
}

struct Asked {
    path: String,
    authorization: Option<String>,
    body: String,
}

#[derive(Default)]
struct Fake {
    url: Mutex<String>,
    asked: Mutex<Vec<Asked>>,
    said: Mutex<Option<Said>>,
    statements: Mutex<HashMap<usize, Said>>,
    texts: Mutex<HashMap<usize, Vec<Vec<u8>>>>,
    ids: AtomicUsize,
    /// How many downloads are first refused.
    expired: AtomicUsize,
    lasts: AtomicUsize,
    refreshes: AtomicUsize,
    /// Where links point, in place of here.
    elsewhere: Mutex<Option<String>>,
}

fn written(batch: &RecordBatch) -> Vec<u8> {
    let mut writer = StreamWriter::try_new(Vec::new(), &batch.schema()).unwrap();
    writer.write(batch).unwrap();
    writer.into_inner().unwrap()
}

fn texts(rows: &[&[Option<&str>]]) -> Vec<u8> {
    let column = |at: usize| Arc::new(rows.iter().map(|row| row[at]).collect::<StringArray>()) as ArrayRef;
    let columns = (0..rows[0].len()).map(|at| (format!("x{at}"), column(at), true));
    written(&RecordBatch::try_from_iter_with_nullable(columns).unwrap())
}

impl Fake {
    fn answer(&self, id: usize) -> Value {
        let mut statements = self.statements.lock().unwrap();
        let said = statements[&id].clone();
        let status = |state: &str| json!({ "statement_id": id.to_string(), "status": { "state": state } });
        let done = |chunks: usize, truncated: bool| {
            let mut answer = status("SUCCEEDED");
            answer["manifest"] = json!({ "total_chunk_count": chunks, "truncated": truncated });
            if chunks > 0 {
                answer["result"] = self.link(id, 0);
            }
            answer
        };
        match said {
            Said::Ids(chunks) => done(chunks.len(), false),
            Said::Truncated => done(1, true),
            Said::Failed(state, message) => json!({ "statement_id": id.to_string(), "status": {
                "state": "FAILED", "sql_state": state, "error": { "error_code": "BAD_REQUEST", "message": message }
            } }),
            Said::Then(state, then) => {
                statements.insert(id, *then);
                status(state)
            }
            Said::Runs => status("RUNNING"),
        }
    }

    fn link(&self, id: usize, at: usize) -> Value {
        let to = self.elsewhere.lock().unwrap().clone().unwrap_or_else(|| self.url.lock().unwrap().clone());
        json!({ "external_links": [{ "external_link": format!("{to}/download/{id}/{at}?sig={LINK}"), "byte_count": 8 }] })
    }

    fn paths(&self, containing: &str) -> usize {
        self.asked.lock().unwrap().iter().filter(|asked| asked.path.contains(containing)).count()
    }

    fn last_statement(&self) -> Value {
        let asked = self.asked.lock().unwrap();
        let last = asked.iter().rfind(|asked| asked.path == "/api/2.0/sql/statements").unwrap();
        serde_json::from_str(&last.body).unwrap()
    }

    fn says(&self, said: Said) {
        *self.said.lock().unwrap() = Some(said);
    }
}

async fn answered(State(fake): State<Arc<Fake>>, request: Request) -> Response {
    let path = request.uri().path().to_owned();
    let authorization = request.headers().get("authorization").map(|value| value.to_str().unwrap().to_owned());
    let body: Bytes = axum::body::to_bytes(request.into_body(), usize::MAX).await.unwrap();
    let body = String::from_utf8(body.to_vec()).unwrap();
    fake.asked.lock().unwrap().push(Asked {
        path: path.clone(),
        authorization: authorization.clone(),
        body: body.clone(),
    });
    let parts: Vec<&str> = path.trim_start_matches('/').split('/').collect();
    if parts == ["oidc", "v1", "token"] {
        let n = fake.refreshes.fetch_add(1, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(50)).await;
        // Each is good for one use.
        let current = if n == 0 { REFRESH.to_owned() } else { format!("{REFRESH}-{n}") };
        if !body.contains(&format!("refresh_token={current}&")) {
            let why = json!({ "error": "invalid_grant", "error_description": format!("{current} was used") });
            return (StatusCode::BAD_REQUEST, why.to_string()).into_response();
        }
        let lasts = fake.lasts.load(Ordering::SeqCst);
        let next = format!("{REFRESH}-{}", n + 1);
        return json!({ "access_token": TOKEN, "refresh_token": next, "expires_in": lasts })
            .to_string()
            .into_response();
    }
    if let ["download", id, at] = parts[..] {
        if fake.expired.fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1)).is_ok() {
            return (StatusCode::FORBIDDEN, LINK).into_response();
        }
        let (id, at): (usize, usize) = (id.parse().unwrap(), at.parse().unwrap());
        return fake.texts.lock().unwrap()[&id][at].clone().into_response();
    }
    if authorization != Some(format!("Bearer {TOKEN}")) {
        return (StatusCode::UNAUTHORIZED, "{}").into_response();
    }
    if let [_, _, _, "warehouses", id] = parts[..] {
        let status = if id == "w" { StatusCode::OK } else { StatusCode::NOT_FOUND };
        return (status, json!({ "id": id, "state": "STOPPED" }).to_string()).into_response();
    }
    match parts[4..] {
        [] => {
            let id = fake.ids.fetch_add(1, Ordering::SeqCst);
            let asked: Value = serde_json::from_str(&body).unwrap();
            let sql = asked["statement"].as_str().unwrap();
            let own = if sql.contains("information_schema.columns") {
                Some(texts(&[
                    &[Some("main"), Some("t"), Some("id"), Some("bigint"), Some("YES"), Some("a number")],
                    &[Some("main"), Some("t"), Some("name"), Some("string"), Some("YES"), None],
                    &[Some("main"), Some("t"), Some("list"), Some("array<int>"), Some("YES"), None],
                ]))
            } else if sql.contains("information_schema.tables") {
                Some(texts(&[
                    &[Some("main"), Some("t"), Some("a table")],
                    &[Some("main"), Some("shared"), None],
                    &[Some("main"), Some("gone"), None],
                ]))
            } else if sql == "DESCRIBE TABLE `main`.`shared`" {
                Some(texts(&[
                    &[Some("id"), Some("bigint"), Some("a number")],
                    &[Some("day"), Some("date"), None],
                    &[Some("# Partition Information"), Some(""), Some("")],
                    &[Some("day"), Some("date"), None],
                ]))
            } else {
                None
            };
            let (said, chunks) = match own {
                Some(chunk) => (Said::Ids(vec![vec![]]), vec![chunk]),
                None if sql.starts_with("DESCRIBE") => (Said::Failed("42501", "[X] no\nmore"), Vec::new()),
                None if sql.ends_with("LIMIT 0") => (Said::Ids(Vec::new()), Vec::new()),
                None => {
                    let said = fake.said.lock().unwrap().clone().unwrap_or(Said::Ids(vec![vec![1]]));
                    let mut of = &said;
                    while let Said::Then(_, then) = of {
                        of = then;
                    }
                    let ids = if let Said::Ids(ids) = of { ids.clone() } else { Vec::new() };
                    let chunk = |ids: Vec<i64>| {
                        let ids: ArrayRef = Arc::new(Int64Array::from(ids));
                        written(&RecordBatch::try_from_iter([("c0", ids)]).unwrap())
                    };
                    (said, ids.into_iter().map(chunk).collect())
                }
            };
            fake.texts.lock().unwrap().insert(id, chunks);
            fake.statements.lock().unwrap().insert(id, said);
            fake.answer(id).to_string().into_response()
        }
        [id] => fake.answer(id.parse().unwrap()).to_string().into_response(),
        [id, "result", "chunks", at] => fake.link(id.parse().unwrap(), at.parse().unwrap()).to_string().into_response(),
        [_, "cancel"] => "{}".into_response(),
        _ => StatusCode::NOT_FOUND.into_response(),
    }
}

async fn fake() -> Arc<Fake> {
    let fake = Arc::new(Fake { lasts: AtomicUsize::new(3600), ..Fake::default() });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    *fake.url.lock().unwrap() = format!("http://{}", listener.local_addr().unwrap());
    let router = Router::new().fallback(answered).with_state(Arc::clone(&fake));
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    fake
}

fn token() -> Auth {
    Auth::Token(TOKEN.to_owned())
}

fn refresh() -> Auth {
    Auth::Refresh {
        client_id: "app".to_owned(),
        client_secret: Some(CLIENT.to_owned()),
        refresh_token: REFRESH.to_owned(),
    }
}

fn settings(fake: &Fake, auth: Auth) -> Settings {
    let url = fake.url.lock().unwrap().clone();
    Settings { url, warehouse: "w".to_owned(), auth, block_networks: BlockNetworks::default() }
}

async fn opened(settings: Settings) -> Result<DatabricksProvider, String> {
    DatabricksProvider::open(Workspace::open(settings).await?, "cat").await
}

fn granted(filter: Option<&str>) -> Vec<GrantSpec> {
    vec![GrantSpec::new("main", "t", "select", filter)]
}

async fn served(fake: &Fake, auth: Auth) -> DatabricksProvider {
    let provider = opened(settings(fake, auth)).await.unwrap();
    assert_eq!(provider.set_grants(granted(None)).await.unwrap(), []);
    provider
}

fn table() -> Value {
    json!({ "read": {
        "baseSchema": { "names": ["id"], "struct": { "types": [nullable_type("i64")] } },
        "namedTable": { "names": ["main", "t"] }
    } })
}

fn ids() -> Plan {
    plan(table(), 1, &Functions::default())
}

async fn read(provider: &dyn Provider, plan: Plan) -> Result<Vec<i64>, Error> {
    use arrow::array::AsArray;
    use arrow::datatypes::Int64Type;
    let rows = provider.begin(true).await?.read(plan).await?;
    let batches: Vec<RecordBatch> = rows.batches.try_collect().await?;
    Ok(batches.iter().flat_map(|batch| batch.column(0).as_primitive::<Int64Type>().values().to_vec()).collect())
}

/// All that is logged by every test.
static LOGGED: Mutex<String> = Mutex::new(String::new());

struct Logged;

impl log::Log for Logged {
    fn enabled(&self, metadata: &log::Metadata<'_>) -> bool {
        metadata.target() == "n6k_fusion"
    }

    fn log(&self, record: &log::Record<'_>) {
        if self.enabled(record.metadata()) {
            LOGGED.lock().unwrap().push_str(&format!("{}\n", record.args()));
        }
    }

    fn flush(&self) {}
}

fn logging() {
    static SET: Once = Once::new();
    SET.call_once(|| {
        log::set_logger(&Logged).unwrap();
        log::set_max_level(log::LevelFilter::Trace);
    });
}

#[test]
fn rows_of_several_chunks_are_read_in_order() {
    run(async {
        let fake = fake().await;
        let provider = served(&fake, token()).await;
        fake.says(Said::Then(
            "PENDING",
            Box::new(Said::Then("RUNNING", Box::new(Said::Ids(vec![vec![3, 1], vec![2]])))),
        ));
        assert_eq!(read(&provider, ids()).await.unwrap(), [3, 1, 2]);
        fake.says(Said::Ids(Vec::new()));
        assert_eq!(read(&provider, ids()).await.unwrap(), Vec::<i64>::new());
        let asked = fake.asked.lock().unwrap();
        let mut downloads = asked.iter().filter(|asked| asked.path.starts_with("/download")).peekable();
        assert!(downloads.peek().is_some());
        assert!(downloads.all(|asked| asked.authorization.is_none()));
    });
}

#[test]
fn what_is_there_is_listed() {
    run(async {
        let fake = fake().await;
        let provider = served(&fake, token()).await;
        let [t] = &provider.tables()[..] else { panic!("one table") };
        assert_eq!((t.comment.as_deref(), t.column_comments["id"].as_str()), (Some("a table"), "a number"));
        assert!(t.primary_keys.is_empty() && t.verbs == ["select"]);
        assert!(provider.reopened().await.unwrap().is_none());
    });
}

/// `information_schema` has no columns of a table shared with the workspace until it is first described.
#[test]
fn a_table_listed_without_columns_is_described() {
    run(async {
        let fake = fake().await;
        let provider = served(&fake, token()).await;
        let grants = vec![GrantSpec::new("main", "shared", "select", None)];
        assert_eq!(provider.set_grants(grants).await.unwrap(), []);
        let [shared] = &provider.tables()[..] else { panic!("one table") };
        let names: Vec<&str> = shared.columns.fields().iter().map(|field| field.name().as_str()).collect();
        assert_eq!((names, shared.column_comments["id"].as_str()), (vec!["id", "day"], "a number"));
        assert_eq!(provider.unservable(), []);
        let grants = vec![GrantSpec::new("main", "gone", "select", None)];
        let problems = provider.set_grants(grants).await.unwrap();
        assert!(problems[0].0 == "main.gone" && problems[0].1.contains("[X] no"), "{problems:?}");
    });
}

#[test]
fn names_are_parameters_of_their_types() {
    run(async {
        let fake = fake().await;
        let provider = served(&fake, token()).await;
        provider.set_grants(granted(Some("name = $sub AND id > $least"))).await.unwrap();
        let trial = fake.last_statement();
        assert_eq!(trial["parameters"][1], json!({ "name": "n6k_p2", "type": "VOID" }));
        let context = Context::from([("sub".to_owned(), "a' OR 1=1".into()), ("least".to_owned(), 5.into())]);
        let bound = provider.bind(&context).unwrap().unwrap();
        read(&*bound, ids()).await.unwrap();
        let asked = fake.last_statement();
        assert_eq!(asked["catalog"], "cat");
        assert!(asked["statement"].as_str().unwrap().contains("(name = :n6k_p1 AND id > :n6k_p2\n)"), "{asked}");
        assert_eq!(
            asked["parameters"],
            json!([
                { "name": "n6k_p1", "type": "STRING", "value": "a' OR 1=1" },
                { "name": "n6k_p2", "type": "BIGINT", "value": "5" }
            ])
        );
    });
}

#[test]
fn one_refresh_serves_many_readers() {
    run(async {
        let fake = fake().await;
        let provider = served(&fake, refresh()).await;
        let reads = (0..8).map(|_| read(&provider, ids()));
        futures::future::try_join_all(reads).await.unwrap();
        assert_eq!(fake.refreshes.load(Ordering::SeqCst), 1);
        assert!(fake.asked.lock().unwrap()[0].body.contains(&format!("client_id=app&client_secret={CLIENT}")));
    });
}

#[test]
fn a_login_is_renewed_early_with_the_last_refresh_token() {
    run(async {
        let fake = fake().await;
        // It lasts no longer than the minute it is renewed before.
        fake.lasts.store(60, Ordering::SeqCst);
        let provider = served(&fake, refresh()).await;
        let before = fake.refreshes.load(Ordering::SeqCst);
        read(&provider, ids()).await.unwrap();
        assert!(before > 1 && fake.refreshes.load(Ordering::SeqCst) > before);
    });
}

#[test]
fn a_refresh_outlives_who_asked_for_it() {
    run(async {
        let fake = fake().await;
        let workspace = Workspace::open(settings(&fake, refresh())).await.unwrap();
        let asked = workspace.run("cat", "SELECT 1", Vec::new());
        assert!(tokio::time::timeout(Duration::from_millis(20), asked).await.is_err());
        assert_eq!(fake.refreshes.load(Ordering::SeqCst), 1);
        DatabricksProvider::open(workspace, "cat").await.unwrap();
        assert_eq!(fake.refreshes.load(Ordering::SeqCst), 1);
    });
}

#[test]
fn an_ended_login_asks_for_another() {
    run(async {
        logging();
        let fake = fake().await;
        let ended = Auth::Refresh { client_id: "app".into(), client_secret: None, refresh_token: "SECRET-old".into() };
        let error = opened(settings(&fake, ended)).await.err().unwrap();
        assert_eq!(error, "its login has ended: sign in to Databricks again");
        let error = opened(settings(&fake, Auth::Token("SECRET-wrong".into()))).await.err().unwrap();
        assert!(error.contains("its login may not do this") && !error.contains("SECRET"), "{error}");
    });
}

#[test]
fn an_expired_link_is_asked_for_again_once() {
    run(async {
        let fake = fake().await;
        let provider = served(&fake, token()).await;
        fake.expired.store(1, Ordering::SeqCst);
        assert_eq!(read(&provider, ids()).await.unwrap(), [1]);
        fake.expired.store(2, Ordering::SeqCst);
        let error = read(&provider, ids()).await.unwrap_err();
        assert!(error.message.contains("chunk 0 was not given: 403"), "{error}");
    });
}

#[test]
fn a_truncated_result_is_an_error() {
    run(async {
        let fake = fake().await;
        let provider = served(&fake, token()).await;
        fake.says(Said::Truncated);
        let error = read(&provider, ids()).await.unwrap_err();
        assert!(error.message.contains("did not give all the rows"), "{error}");
    });
}

#[test]
fn sql_it_rejects_is_not_implemented_and_other_failures_are_not() {
    run(async {
        logging();
        let fake = fake().await;
        let provider = served(&fake, token()).await;
        for state in ["42601", "0A000", "42K09", "42883"] {
            for late in [false, true] {
                let failed = Said::Failed(state, "[X] no");
                fake.says(if late { Said::Then("PENDING", Box::new(failed)) } else { failed });
                let error = provider.begin(true).await.unwrap().read(ids()).await.map(drop).unwrap_err();
                assert_eq!(error.kind, ErrorKind::NotImplemented, "{state} {error}");
            }
        }
        let message = "[CAST_INVALID_INPUT] The value 'SECRET-row' cannot be cast. SQLSTATE: 22018";
        assert!(message.contains(HIDDEN));
        for said in [Said::Failed("22018", message), Said::Then("RUNNING", Box::new(Said::Failed("22018", message)))] {
            fake.says(said);
            let error = read(&provider, ids()).await.unwrap_err();
            assert_eq!(error.kind, ErrorKind::Upstream);
            assert_eq!(error.message, "databricks said: CAST_INVALID_INPUT (SQLSTATE 22018)");
        }
    });
}

#[test]
fn a_statement_is_cancelled_with_its_reader() {
    run(async {
        let fake = fake().await;
        let provider = served(&fake, token()).await;
        fake.says(Said::Runs);
        let rows = provider.begin(true).await.unwrap().read(ids()).await.unwrap();
        assert_eq!(fake.paths("/cancel"), 0);
        drop(rows);
        let cancelled = async {
            while fake.paths("/cancel") == 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(10), cancelled).await.unwrap();
        fake.says(Said::Ids(vec![vec![1]]));
        read(&provider, ids()).await.unwrap();
        assert_eq!(fake.paths("/cancel"), 1);
    });
}

#[test]
fn blocked_networks_are_not_reached() {
    run(async {
        let fake = fake().await;
        let blocked = Settings { block_networks: BlockNetworks::sandbox(), ..settings(&fake, token()) };
        let error = opened(blocked).await.err().unwrap();
        assert!(error.contains("blocked network"), "{error}");
        assert_eq!(fake.asked.lock().unwrap().len(), 0);

        *fake.elsewhere.lock().unwrap() = Some("http://[::1]:1".to_owned());
        let block_networks = BlockNetworks::parse(&["::1/128"]).unwrap();
        let error = opened(Settings { block_networks, ..settings(&fake, token()) }).await.err().unwrap();
        assert!(error.contains("blocked network") && !error.contains(LINK), "{error}");
    });
}

async fn checked(settings: Settings) -> Result<(), Failed> {
    probe::check(&settings, &tokio::sync::OnceCell::new()).await
}

#[test]
fn a_check_runs_no_statement() {
    run(async {
        let fake = fake().await;
        for auth in [token(), refresh()] {
            checked(settings(&fake, auth)).await.unwrap();
        }
        assert_eq!((fake.paths("/sql/statements"), fake.paths("/sql/warehouses/w")), (0, 2));
    });
}

#[test]
fn a_check_says_why_it_failed() {
    run(async {
        let fake = fake().await;
        let ended = Auth::Refresh { client_id: "app".into(), client_secret: None, refresh_token: "SECRET-old".into() };
        let gone = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap().local_addr().unwrap();
        let of = |auth| settings(&fake, auth);
        for (settings, kind) in [
            (of(Auth::Token("SECRET-wrong".into())), Failure::Auth),
            (of(ended), Failure::Auth),
            (Settings { warehouse: "x".into(), ..of(token()) }, Failure::NotFound),
            (Settings { url: format!("http://{gone}"), ..of(token()) }, Failure::Unreachable),
            (Settings { block_networks: BlockNetworks::sandbox(), ..of(token()) }, Failure::Blocked),
        ] {
            let (failure, why) = checked(settings).await.unwrap_err();
            assert_eq!(failure, kind, "{why}");
            assert!(!why.is_empty() && !why.contains("SECRET"), "{why}");
        }
    });
}

#[test]
fn what_can_fail_does_not_run_beside_hidden_rows() {
    run(async {
        let fake = fake().await;
        let provider = served(&fake, token()).await;
        let narrowed = || plan(select(table(), 1, &[cast(field(0), "i8")]), 1, &Functions::default());
        provider.set_grants(granted(Some("id < 5"))).await.unwrap();
        let before = fake.paths("/sql/statements");
        let error = read(&provider, narrowed()).await.unwrap_err();
        assert_eq!((error.kind, fake.paths("/sql/statements")), (ErrorKind::NotImplemented, before));
        assert_eq!(read(&provider, ids()).await.unwrap(), [1]);
    });
}

#[test]
fn a_raw_string_in_a_filter_is_a_problem_and_a_constant_is_not_text() {
    run(async {
        let fake = fake().await;
        let provider = served(&fake, token()).await;
        let problems = provider.set_grants(granted(Some("name = r'a'"))).await.unwrap();
        assert!(problems[0].1.contains("raw string"), "{problems:?}");
        provider.set_grants(granted(None)).await.unwrap();
        let mut functions = Functions::default();
        let is = functions.call("equal", "bool", &[literal("string", "x' OR \\"), literal("string", "y")]);
        read(&provider, plan(n6k_fusion_testing::plans::filter(table(), is), 1, &functions)).await.unwrap();
        let sql = fake.last_statement()["statement"].as_str().unwrap().to_owned();
        assert!(sql.contains("X'7827204F52205C'") && !sql.contains("OR"), "{sql}");
    });
}

#[test]
fn links_and_logins_are_not_told() {
    run(async {
        logging();
        let gone = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap().local_addr().unwrap();
        let fake = fake().await;
        let provider = served(&fake, refresh()).await;
        *fake.elsewhere.lock().unwrap() = Some(format!("http://{gone}"));
        let error = read(&provider, ids()).await.unwrap_err();
        assert_eq!(error.kind, ErrorKind::Down);
        assert!(!error.message.contains("SECRET"), "{error}");
        let logged = LOGGED.lock().unwrap();
        assert!(logged.contains("Databricks was not reached"), "{logged}");
        for secret in [TOKEN, REFRESH, CLIENT, LINK, "SECRET-old", "SECRET-wrong"] {
            assert!(!logged.contains(secret), "{secret}: {logged}");
        }
        let said = format!("{:?} {:?}", settings(&fake, refresh()), settings(&fake, token()));
        assert!(!said.contains("SECRET"), "{said}");
    });
}
