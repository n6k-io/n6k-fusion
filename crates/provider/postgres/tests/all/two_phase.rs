//! Transactions that write two Postgres databases. A server has two-phase commit if its
//! `max_prepared_transactions` is not 0; at most one database written may be without (docs/objective.md).

use std::io::{BufRead, BufReader};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use n6k_fusion_protocol::provider::Provider;
use n6k_fusion_testing::client::{Client, ipc};
use n6k_fusion_testing::memory::{batch, row};
use n6k_fusion_testing::plans::captured;
use n6k_fusion_testing::{run, serving};

use crate::upstream::{connect, open};

const ON: u32 = 10;
const OFF: u32 = 0;

/// A Postgres server of the test's own.
struct Temporary {
    server: Child,
    data: PathBuf,
    port: u16,
    admin: tokio_postgres::Client,
}

/// One of the programs installed beside `postgres`.
fn program(name: &str) -> Command {
    let path = std::env::var_os("PATH").unwrap();
    let postgres = std::env::split_paths(&path).find_map(|at| at.join("postgres").canonicalize().ok());
    Command::new(postgres.expect("postgres is not on the PATH").with_file_name(name))
}

impl Temporary {
    async fn start(max_prepared_transactions: u32) -> Self {
        static STARTED: AtomicUsize = AtomicUsize::new(0);
        let n = STARTED.fetch_add(1, Ordering::Relaxed);
        let data = std::env::temp_dir().join(format!("n6k_fusion_{}_{n}", std::process::id()));
        let user = std::env::var("USER").unwrap();
        let made =
            program("initdb").arg("-D").arg(&data).args(["-A", "trust", "--no-sync", "-U", &user]).output().unwrap();
        assert!(made.status.success(), "{}", String::from_utf8_lossy(&made.stderr));
        let port = std::net::TcpListener::bind("localhost:0").unwrap().local_addr().unwrap().port();
        let mut server = program("postgres")
            .arg("-D")
            .arg(&data)
            .args(["-p", &port.to_string(), "-c", "listen_addresses=localhost", "-c", "unix_socket_directories="])
            .args(["-c", "fsync=off", "-c", &format!("max_prepared_transactions={max_prepared_transactions}")])
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut said = BufReader::new(server.stderr.take().unwrap()).lines().map(Result::unwrap);
        assert!(said.any(|line| line.contains("ready to accept connections")), "the temporary Postgres did not start");
        // It stops at a pipe that is full.
        std::thread::spawn(move || said.for_each(drop));
        let admin = connect("postgres", port).await.unwrap();
        let items = "CREATE SCHEMA main;
            CREATE TABLE main.items (id bigint UNIQUE DEFERRABLE INITIALLY DEFERRED, name text,
                                     price double precision, cat text)";
        admin.batch_execute(items).await.unwrap();
        Self { server, data, port, admin }
    }

    async fn database(&self) -> Arc<dyn Provider> {
        open("postgres", self.port, &["items"]).await
    }

    async fn count(&self, of: &str) -> i64 {
        self.admin.query_one(&format!("SELECT count(*) FROM {of}"), &[]).await.unwrap().get(0)
    }
}

impl Drop for Temporary {
    fn drop(&mut self) {
        let _ = program("pg_ctl").arg("-D").arg(&self.data).args(["-m", "immediate", "stop"]).output();
        let _ = self.server.kill();
        let _ = self.server.wait();
        let _ = std::fs::remove_dir_all(&self.data);
    }
}

/// Inserts row 9 into each, and commits. In `refuses`, 9 is taken: a deferred constraint, so only its
/// `COMMIT` (or `PREPARE TRANSACTION`) can tell. Returns what is then in each.
async fn write_both(servers: &[Temporary; 2], links: usize, refuses: Option<usize>) -> (Result<(), String>, [i64; 2]) {
    for server in servers {
        server.admin.batch_execute("TRUNCATE main.items").await.unwrap();
    }
    if let Some(i) = refuses {
        servers[i].admin.batch_execute("INSERT INTO main.items VALUES (9)").await.unwrap();
    }
    let served = serving([("a", servers[0].database().await), ("b", servers[1].database().await)]);
    let mut client = Client::new(&served, &["a", "b"]).await;
    let first = client.link(1, Some("t"));
    let second = if links == 1 { first } else { client.link(2, Some("t")) };
    let rows = ipc(&batch(&[row(9, "n", 1.0, "x")]));
    let outcome = async {
        for (link, catalog) in [(first, "a"), (second, "b")] {
            client.insert_with(link, &captured("insert", &[("catalog", catalog.into())]), &rows);
            client.reply(link).await?;
        }
        client.end(first, "COMMIT").await?;
        if links == 2 { client.end(second, "COMMIT").await } else { Ok(()) }
    }
    .await;
    drop(client);
    let left = [servers[0].count("main.items").await, servers[1].count("main.items").await];
    for server in servers {
        assert_eq!(server.count("pg_prepared_xacts").await, 0, "a prepared transaction is left behind");
    }
    (outcome, left)
}

async fn both_are_saved(settings: [u32; 2]) {
    let servers = [Temporary::start(settings[0]).await, Temporary::start(settings[1]).await];
    for links in [1, 2] {
        assert_eq!(write_both(&servers, links, None).await, (Ok(()), [1, 1]), "over {links} links");
    }
}

async fn both_fail_together(settings: [u32; 2]) {
    let servers = [Temporary::start(settings[0]).await, Temporary::start(settings[1]).await];
    for (refuses, before) in [(0, [1, 0]), (1, [0, 1])] {
        let (outcome, left) = write_both(&servers, 1, Some(refuses)).await;
        let error = outcome.unwrap_err();
        assert!(error.contains("violates unique constraint"), "{error}");
        assert_eq!(left, before, "database {refuses} refuses");
    }
}

#[test]
#[should_panic(expected = "which n6k-fusion does not do yet")]
fn on_and_on_is_not_supported_yet() {
    run(both_are_saved([ON, ON]));
}

#[test]
#[should_panic(expected = "which n6k-fusion does not do yet")]
fn on_and_off_is_not_supported_yet() {
    run(both_are_saved([ON, OFF]));
}

#[test]
#[ignore = "needs two-phase commit"]
fn on_and_on_fail_together() {
    run(both_fail_together([ON, ON]));
}

#[test]
#[ignore = "needs two-phase commit"]
fn on_and_off_fail_together() {
    run(both_fail_together([ON, OFF]));
}

#[test]
fn off_and_off_are_refused() {
    run(async {
        let servers = [Temporary::start(OFF).await, Temporary::start(OFF).await];
        for links in [1, 2] {
            let (outcome, left) = write_both(&servers, links, None).await;
            let error = outcome.unwrap_err();
            assert!(error.contains("two-phase commit"), "{error}");
            assert_eq!(left, [0, 0], "over {links} links");
        }
    });
}
