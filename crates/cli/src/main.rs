mod auth;
mod catalogs;
mod config;
mod duckdb_login;
mod http;
mod kinds;
mod login;
mod mcp;
mod pg;
mod socket;
mod sql;
mod whats_next;

use std::io::{ErrorKind, IsTerminal};
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use clap::{Parser, Subcommand};
use n6k_fusion_common::memory::ServerMemory;
use n6k_fusion_protocol::limits::Limit;
use n6k_fusion_serving::event::Events;
use n6k_fusion_serving::places::Parallel;
use n6k_fusion_serving::served::Served;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::time::{sleep, timeout};
use tracing::{error, info, warn};
use tracing_subscriber::EnvFilter;

use crate::auth::{Auth, Oidc};
use crate::catalogs::Catalogs;
use crate::config::schema::Which;
use crate::http::Web;
use crate::socket::Host;

/// Planning recurses into a client's plan, as in `crates/py`.
const WORKER_STACK: usize = 64 * 1024 * 1024;
const GRACE: Duration = Duration::from_secs(10);
const LONG_VERSION: &str = concat!(env!("CARGO_PKG_VERSION"), " (", env!("N6K_FUSION_BUILD"), ")");

/// Serve Postgres, files and other n6k servers to n6k clients.
#[derive(Parser)]
#[command(name = "n6k-fusion", version, long_version = LONG_VERSION, subcommand_negates_reqs = true)]
struct Flags {
    #[command(subcommand)]
    command: Option<Command>,

    /// YAML file of what to serve, and how to reach it; `n6k-fusion schema connections` describes it
    #[arg(long, value_name = "FILE", env = "N6K_FUSION_CONNECTIONS", required = true)]
    connections: Option<PathBuf>,

    /// YAML file of what clients may do with it; `n6k-fusion schema perms` describes it
    #[arg(long, value_name = "FILE", env = "N6K_FUSION_PERMS", required = true)]
    perms: Option<PathBuf>,

    /// Address to listen on [default: :8080, or :$PORT]
    #[arg(long, value_name = "HOST:PORT")]
    addr: Option<String>,

    /// Address to serve Postgres's wire protocol on, for psql and its kind [default: not served]
    #[arg(long, value_name = "HOST:PORT")]
    pg_addr: Option<String>,

    /// Token that clients must present
    #[arg(long, value_name = "KEY", env = "N6K_FUSION_API_KEY", hide_env_values = true)]
    api_key: Option<String>,

    /// OIDC issuer whose JWTs clients must present; their claims are $name in perms.yml. `n6k-fusion oidc discover` finds
    /// what else it takes
    #[arg(long, value_name = "URL", env = "N6K_FUSION_OIDC_ISSUER_URL")]
    oidc_issuer_url: Option<String>,

    /// The aud claim of those JWTs
    #[arg(long, value_name = "AUD", env = "N6K_FUSION_OIDC_AUDIENCE")]
    oidc_audience: Option<String>,

    /// Public client that clients sign in with, told to those that ask
    #[arg(long, value_name = "ID", env = "N6K_FUSION_OIDC_CLIENT_ID")]
    oidc_client_id: Option<String>,

    /// Serve anyone who can reach the port
    #[arg(long, env = "N6K_FUSION_NO_AUTH")]
    no_auth: bool,

    /// Browser origin that may connect; may be repeated [default: any]
    #[arg(long, value_name = "ORIGIN", env = "N6K_FUSION_ALLOW_ORIGIN", value_delimiter = ',')]
    allow_origin: Vec<String>,

    /// Clients served at once; 0 for no limit
    #[arg(long, value_name = "N", default_value_t = 0)]
    max_connections: usize,

    /// Roll back a transaction that has waited this long for its client, such as 5m [default: never]
    #[arg(long, value_name = "DURATION", value_parser = humantime::parse_duration)]
    idle_transaction_timeout: Option<Duration>,

    /// MiB held for all clients together
    #[arg(long, value_name = "MIB", default_value_t = 1024, value_parser = clap::value_parser!(u32).range(1..))]
    memory_limit: u32,

    /// MiB held for each client
    #[arg(long, value_name = "MIB", default_value_t = 256, value_parser = clap::value_parser!(u32).range(1..))]
    client_memory_limit: u32,

    /// Parts each query is split into to run side by side [default: one for each core]
    #[arg(long, value_name = "N")]
    query_cores: Option<NonZeroUsize>,

    /// Stop a query this has worked on for this long, such as 1m, not counting waits for its client [default: never]
    #[arg(long, value_name = "DURATION", value_parser = humantime::parse_duration)]
    query_time: Option<Duration>,

    /// Queries run at once, a transaction counting until it ends [default: no limit]
    #[arg(long, value_name = "N", requires = "idle_transaction_timeout")]
    parallel_queries: Option<NonZeroUsize>,

    /// Queries run at once for each client [default: no limit]
    #[arg(long, value_name = "N", requires = "idle_transaction_timeout")]
    client_parallel_queries: Option<NonZeroUsize>,

    /// How long a query waits for others to end, where too many run
    #[arg(long, value_name = "DURATION", default_value = "10s", value_parser = humantime::parse_duration)]
    queue_time: Duration,

    /// Open everything as it would be to start, say what is wrong with it, and exit
    #[arg(long)]
    check: bool,

    /// For a connections.yml that is not trusted: no local files, no internal networks, no environment variables
    #[arg(long, env = "N6K_FUSION_SANDBOX")]
    sandbox: bool,

    /// Log more
    #[arg(long, env = "N6K_FUSION_DEBUG")]
    debug: bool,

    /// Log JSON lines
    #[arg(long, env = "N6K_FUSION_JSON_LOGGING")]
    json_logging: bool,
}

#[derive(Subcommand)]
enum Command {
    /// Print the JSON Schema that connections.yml or perms.yml is checked against
    Schema { which: Which },
    /// Open each catalog of connections.yml and print what it has: tables, columns and RPCs, before any grant
    Inspect {
        /// YAML file of what to serve, and how to reach it
        #[arg(long, value_name = "FILE", env = "N6K_FUSION_CONNECTIONS")]
        connections: PathBuf,

        /// Print a perms.yml of every table and RPC instead, none of them granted
        #[arg(long)]
        perms_template: bool,
    },
    /// Say what is left to set up in this folder, and what to ask to do it
    WhatsNext {
        /// Begin with how an agent is to set it up
        #[arg(long)]
        agent: bool,

        /// Print every step, between lines of ---, in place of the next one
        #[arg(long)]
        all: bool,
    },
    /// Sign in with an OIDC issuer, and see what the server would make of it
    #[command(subcommand)]
    Oidc(OidcCommand),
    /// Sign in to a running server, as its users do
    #[command(subcommand)]
    Auth(AuthCommand),
    /// Connect to a running server as a user, with the saved token, and print the catalogs and tables it serves them
    Sql {
        /// The server, as host:port, n6k://host:port or n6ks://host:port
        #[arg(long, value_name = "URL")]
        server: String,

        /// For a server that takes an API key
        #[arg(long, value_name = "KEY", env = "N6K_FUSION_API_KEY", hide_env_values = true)]
        api_key: Option<String>,
    },
    /// Open psql on a running server's pg wire, signing in as its users do
    Psql {
        /// The server, as host:port, n6k://host:port or n6ks://host:port
        #[arg(long, value_name = "URL")]
        server: String,

        /// For a server that takes an API key: given to psql as its password
        #[arg(long, value_name = "KEY", env = "N6K_FUSION_API_KEY", hide_env_values = true)]
        api_key: Option<String>,

        /// Print psql's connection string, and run nothing
        #[arg(long)]
        print: bool,
    },
}

#[derive(Subcommand)]
enum AuthCommand {
    /// Sign in with the issuer and client the server names, and save the tokens to .env
    Login {
        /// The server, as host:port, n6k://host:port or n6ks://host:port
        server: String,

        /// Also store the login as a DuckDB secret, with the duckdb on PATH, so that ATTACH signs in by itself
        #[arg(long)]
        duckdb: bool,

        #[command(flatten)]
        redirect: Redirect,
    },
}

#[derive(Subcommand)]
enum OidcCommand {
    /// Find what the issuer offers a CLI, and the client to create there
    Discover {
        #[command(flatten)]
        issuer: Issuer,

        #[command(flatten)]
        redirect: Redirect,
    },
    /// Sign in, save the token to .env, and print its claims
    Login {
        #[command(flatten)]
        issuer: Issuer,

        #[command(flatten)]
        client: Client,

        /// The audience the server is to be given: with it, check the token as the server would
        #[arg(long, value_name = "AUD", env = "N6K_FUSION_OIDC_AUDIENCE")]
        oidc_audience: Option<String>,

        #[command(flatten)]
        redirect: Redirect,
    },
    /// With the saved token: which claims perms.yml reads, and which catalogs this user would be served
    Perms {
        #[command(flatten)]
        issuer: Issuer,

        #[command(flatten)]
        client: Client,

        /// The audience the server is to be given: with it, check the token as the server would
        #[arg(long, value_name = "AUD", env = "N6K_FUSION_OIDC_AUDIENCE")]
        oidc_audience: Option<String>,

        #[arg(long, value_name = "FILE", env = "N6K_FUSION_CONNECTIONS")]
        connections: PathBuf,

        #[arg(long, value_name = "FILE", env = "N6K_FUSION_PERMS")]
        perms: PathBuf,
    },
}

#[derive(clap::Args)]
struct Issuer {
    /// The OIDC issuer's URL
    #[arg(long, value_name = "URL", env = "N6K_FUSION_OIDC_ISSUER_URL")]
    oidc_issuer_url: String,
}

#[derive(clap::Args)]
struct Client {
    /// A public client of the issuer
    #[arg(long, value_name = "ID", env = "N6K_FUSION_OIDC_CLIENT_ID")]
    oidc_client_id: String,
}

#[derive(clap::Args)]
struct Redirect {
    /// Where browser sign-in comes back: a redirect URI the client allows, which reaches this machine; it is
    /// listened at in plain HTTP [default: http://127.0.0.1/_n6k/callback, on any port]
    #[arg(long, value_name = "URL", env = "N6K_FUSION_OIDC_REDIRECT_URI")]
    oidc_redirect_uri: Option<String>,
}

fn main() -> ExitCode {
    // Variables already set are kept.
    let dotenv = dotenvy::dotenv();
    let flags = Flags::parse();
    if let Some(Command::Schema { which }) = flags.command {
        print!("{}", which.text());
        return ExitCode::SUCCESS;
    }
    log_to_stderr(&flags);
    match dotenv {
        Ok(path) => info!("read {}", path.display()),
        Err(why) if why.not_found() => {}
        Err(why) => {
            error!(".env: {why}");
            return ExitCode::FAILURE;
        }
    }
    // Not the one read, which may be of a folder above.
    let env_file = PathBuf::from(".env");
    let runtime = tokio::runtime::Builder::new_multi_thread().enable_all().thread_stack_size(WORKER_STACK).build();
    let runtime = match runtime {
        Ok(runtime) => runtime,
        Err(why) => {
            error!("{why}");
            return ExitCode::FAILURE;
        }
    };
    let done = runtime.block_on(async {
        match flags.command {
            Some(Command::Inspect { connections, perms_template }) => {
                tokio::spawn(inspect(connections, perms_template)).await
            }
            Some(Command::WhatsNext { agent, all }) => {
                tokio::spawn(async move {
                    match all {
                        true => print!("{}", whats_next::all(agent)),
                        false => print!("{}", whats_next::whats_next(flags, agent).await?),
                    }
                    Ok(())
                })
                .await
            }
            Some(Command::Sql { server, api_key }) => {
                tokio::spawn(async move {
                    print!("{}", sql::connected(&sql::n6k_url(&server), api_key.as_deref(), &env_file).await?);
                    Ok(())
                })
                .await
            }
            Some(Command::Psql { server, api_key, print }) => {
                tokio::spawn(async move {
                    let told = sql::psql_of(&sql::n6k_url(&server)).await?;
                    match print {
                        true => println!("{told}"),
                        false => psql(&told, api_key.as_deref())?,
                    }
                    Ok(())
                })
                .await
            }
            Some(Command::Auth(AuthCommand::Login { server, duckdb, redirect })) => {
                tokio::spawn(auth_login(server, duckdb, redirect, env_file)).await
            }
            Some(Command::Oidc(command)) => tokio::spawn(oidc(command, env_file)).await,
            _ => tokio::spawn(run(flags)).await,
        }
    });
    runtime.shutdown_background();
    match done.unwrap_or_else(|why| Err(why.to_string())) {
        Ok(()) => ExitCode::SUCCESS,
        Err(why) => {
            error!("{why}");
            ExitCode::FAILURE
        }
    }
}

fn log_to_stderr(flags: &Flags) {
    let level = if flags.debug { "debug" } else { "info" };
    let filter = EnvFilter::new(format!("warn,n6k_fusion={level}"));
    let log = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(false)
        .with_ansi(std::io::stderr().is_terminal())
        .with_writer(std::io::stderr);
    if flags.json_logging { log.json().init() } else { log.init() }
}

/// What a variable gives as empty is not given.
fn given(flag: &Option<String>) -> Option<String> {
    flag.clone().filter(|value| !value.is_empty())
}

/// None is any. One that is empty is refused, since it would be too.
fn origins(flags: &Flags) -> Result<Vec<String>, String> {
    if flags.allow_origin.iter().any(|origin| origin.trim().is_empty()) {
        return Err("--allow-origin is empty: give an origin, or * for any".to_owned());
    }
    Ok(flags.allow_origin.clone())
}

fn auth(flags: &Flags) -> Result<Auth, String> {
    let (issuer, audience) = (given(&flags.oidc_issuer_url), given(&flags.oidc_audience));
    let client = given(&flags.oidc_client_id);
    if issuer.is_none() && (flags.no_auth || given(&flags.api_key).is_some()) {
        for (flag, value) in [("--oidc-audience", &audience), ("--oidc-client-id", &client)] {
            if value.is_some() {
                return Err(format!("{flag} needs --oidc-issuer-url"));
            }
        }
    }
    match (given(&flags.api_key), issuer, flags.no_auth) {
        (Some(key), None, false) => Ok(Auth::ApiKey(key)),
        (None, Some(issuer), false) => {
            let audience = audience.ok_or("--oidc-issuer-url needs --oidc-audience")?;
            Ok(Auth::Oidc(Oidc::new(issuer, audience)?))
        }
        (None, None, true) => Ok(Auth::None),
        _ => Err("give one of --api-key, --oidc-issuer-url or --no-auth".to_owned()),
    }
}

fn resource(flags: &Flags) -> Option<Value> {
    let (issuer, audience) = (given(&flags.oidc_issuer_url)?, given(&flags.oidc_audience)?);
    let client = given(&flags.oidc_client_id)?;
    Some(json!({ "resource": audience, "authorization_servers": [issuer], "client_id": client }))
}

/// Without a host, every interface.
async fn bound(addr: Option<&str>) -> Result<TcpListener, String> {
    let port = std::env::var("PORT").ok().filter(|port| !port.is_empty());
    let addr = addr.map_or_else(|| format!(":{}", port.as_deref().unwrap_or("8080")), str::to_owned);
    let listener = match addr.strip_prefix(':') {
        Some(port) => match TcpListener::bind(format!("[::]:{port}")).await {
            Ok(listener) => Ok(listener),
            Err(e) if e.kind() == ErrorKind::AddrInUse => Err(e),
            Err(_) => TcpListener::bind(format!("0.0.0.0:{port}")).await,
        },
        None => TcpListener::bind(&addr).await,
    };
    listener.map_err(|e| format!("cannot listen on {addr}: {e}"))
}

async fn inspect(connections: PathBuf, perms_template: bool) -> Result<(), String> {
    let connections = config::load_connections(&connections, false)?;
    let (described, problems) = match perms_template {
        true => catalogs::perms_template(&connections).await,
        false => catalogs::described(&connections).await,
    };
    print!("{described}");
    if problems.is_empty() { Ok(()) } else { Err(problems.join("\n")) }
}

async fn oidc(command: OidcCommand, env_file: PathBuf) -> Result<(), String> {
    let (told, refusal) = match command {
        OidcCommand::Discover { issuer, redirect } => {
            print!("{}", login::report(&issuer.oidc_issuer_url, redirect.oidc_redirect_uri.as_deref()).await?);
            return Ok(());
        }
        OidcCommand::Login { issuer, client, oidc_audience, redirect } => {
            let (issuer, client, redirect) =
                (issuer.oidc_issuer_url, client.oidc_client_id, redirect.oidc_redirect_uri);
            let signed_in = login::login(&issuer, &client, redirect.as_deref(), &env_file).await?;
            login::signed_in(&issuer, &signed_in.tokens.access_token, oidc_audience.as_deref(), None).await?
        }
        OidcCommand::Perms { issuer, client, oidc_audience, connections, perms } => {
            let config = config::load(&connections, &perms, false)?;
            let token = login::saved_token(&issuer.oidc_issuer_url, &client.oidc_client_id, &env_file).await?;
            login::signed_in(&issuer.oidc_issuer_url, &token, oidc_audience.as_deref(), Some(&config)).await?
        }
    };
    print!("{told}");
    match refusal {
        Some(why) => Err(format!("the server would refuse this token: {why}")),
        None => Ok(()),
    }
}

async fn auth_login(server: String, duckdb: bool, redirect: Redirect, env_file: PathBuf) -> Result<(), String> {
    let server = sql::n6k_url(&server);
    let (issuer, client) = sql::signs_in_with(&server).await?;
    let signed_in = login::login(&issuer, &client, redirect.oidc_redirect_uri.as_deref(), &env_file).await?;
    if duckdb {
        eprintln!("{}", duckdb_login::store(&server, &client, &signed_in)?);
    }
    Ok(())
}

/// Becomes psql, where it can.
fn psql(connection: &str, password: Option<&str>) -> Result<(), String> {
    let mut command = std::process::Command::new("psql");
    command.arg(connection);
    if let Some(password) = password {
        command.env("PGPASSWORD", password);
    }
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        Err(format!("psql: {}", command.exec()))
    }
    #[cfg(not(unix))]
    match command.status() {
        Ok(status) if status.success() => Ok(()),
        Ok(status) => Err(format!("psql: {status}")),
        Err(why) => Err(format!("psql: {why}")),
    }
}

async fn run(flags: Flags) -> Result<(), String> {
    let (auth, origins) = (auth(&flags)?, origins(&flags)?);
    let knows_clients = matches!(auth, Auth::Oidc(_));
    let (Some(connections), Some(perms)) = (&flags.connections, &flags.perms) else {
        unreachable!("clap requires them without a command");
    };
    let config = config::load(connections, perms, flags.sandbox)?;
    let limited = config.iter().find(|(_, of)| of.limits.as_ref().is_some_and(|limits| limits.places.is_some()));
    if let (Some((name, _)), None) = (limited, flags.idle_transaction_timeout) {
        return Err(format!("{name} has parallel_queries, which needs --idle-transaction-timeout"));
    }
    let names: Vec<String> = config.keys().cloned().collect();
    let (ready, opened) = tokio::join!(auth.ready(), catalogs::open_all(config, knows_clients));
    let opened = match (ready, opened) {
        (Ok(()), Ok(opened)) => opened,
        (ready, opened) => {
            let problems: Vec<String> = ready.err().into_iter().chain(opened.err().into_iter().flatten()).collect();
            return Err(problems.join("\n"));
        }
    };
    if flags.check {
        return Ok(());
    }
    let listener = bound(flags.addr.as_deref()).await?;
    let at = listener.local_addr().map_err(|e| e.to_string())?;
    let pg_listener = match &flags.pg_addr {
        Some(addr) => Some(bound(Some(addr)).await?),
        None => None,
    };
    let pg_at = pg_listener.as_ref().map(TcpListener::local_addr).transpose().map_err(|e| e.to_string())?;

    let memory = ServerMemory::new((flags.memory_limit as usize) << 20, (flags.client_memory_limit as usize) << 20);
    let served = Served::within(memory, flags.idle_transaction_timeout, Events::default());
    let parallel = Parallel {
        of_servers: flags.parallel_queries.map(Limit::new),
        of_client: flags.client_parallel_queries,
        queue_time: flags.queue_time,
    };
    let served = served.with_query_cores(flags.query_cores).with_query_time(flags.query_time).with_parallel(parallel);
    let served = Arc::new(served);
    let (catalogs, mut failures) = Catalogs::start(Arc::clone(&served), opened)?;
    if matches!(auth, Auth::None) {
        warn!("--no-auth: anyone who can reach {at} is served");
    }

    let (close, mut closing) = watch::channel(false);
    let connected = Arc::new(AtomicUsize::new(0));
    let host = Arc::new(Host { served, catalogs: Arc::clone(&catalogs), auth, closing: closing.clone() });
    let web = Web {
        host: Arc::clone(&host),
        origins,
        max_connections: flags.max_connections,
        connected: Arc::clone(&connected),
        resource: resource(&flags),
        pg_port: pg_at.map(|at| at.port()),
    };
    let signs_in = resource(&flags).is_some();
    let service = http::router(Arc::new(web)).into_make_service_with_connect_info::<SocketAddr>();
    let serving = axum::serve(listener, service).with_graceful_shutdown(async move {
        let _ = closing.wait_for(|closing| *closing).await;
    });
    let mut serving = tokio::spawn(async move { serving.await });
    info!("listening on {at}");
    if let (Some(listener), Some(pg_at)) = (pg_listener, pg_at) {
        tokio::spawn(pg::serve(listener, host, Arc::clone(&connected), flags.max_connections));
        info!("pg wire on {pg_at}");
    }
    eprint!("{}", attach_with(&dialable(at), &names, signs_in));

    let stopped_by = tokio::select! {
        signalled = signalled() => signalled,
        Some(why) = failures.recv() => Err(why),
        served = &mut serving => {
            return Err(match served {
                Ok(Err(why)) => format!("no longer listening: {why}"),
                Err(why) => format!("no longer listening: {why}"),
                Ok(Ok(())) => "no longer listening".to_owned(),
            });
        }
    };
    info!("shutting down");
    let _ = close.send(true);
    let stopped = timeout(GRACE, async {
        let _ = serving.await;
        while connected.load(Ordering::SeqCst) > 0 {
            sleep(Duration::from_millis(20)).await;
        }
    });
    if stopped.await.is_err() {
        warn!("stopped with clients still connected");
    }
    stopped_by
}

/// How clients sign in and attach, to copy.
fn attach_with(at: &str, names: &[String], signs_in: bool) -> String {
    let mut out = String::from("\n");
    if signs_in {
        let exe = std::env::args().next().unwrap_or_else(|| "n6k-fusion".to_owned());
        out.push_str(&format!("  sign in once:\n\n    {exe} auth login --duckdb {at}\n\n  then attach with:\n\n"));
    } else {
        out.push_str("  attach with:\n\n");
    }
    for name in names {
        out.push_str(&format!("    ATTACH 'n6k://{at}' AS \"{name}\" (TYPE n6k, CATALOG '{name}');\n"));
    }
    out.push('\n');
    out
}

fn dialable(at: SocketAddr) -> String {
    if at.ip().is_unspecified() { format!("localhost:{}", at.port()) } else { at.to_string() }
}

#[cfg(unix)]
async fn signalled() -> Result<(), String> {
    use tokio::signal::unix::{SignalKind, signal};
    let on = |kind| signal(kind).map_err(|e| e.to_string());
    let (mut stop, mut interrupt) = (on(SignalKind::terminate())?, on(SignalKind::interrupt())?);
    tokio::select! {
        _ = stop.recv() => Ok(()),
        _ = interrupt.recv() => Ok(()),
    }
}

#[cfg(not(unix))]
async fn signalled() -> Result<(), String> {
    tokio::signal::ctrl_c().await.map_err(|e| e.to_string())
}
