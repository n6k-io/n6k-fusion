mod auth;
mod catalogs;
mod config;
mod http;
mod kinds;
mod login;
mod mcp;
mod socket;
mod sql;

use std::io::{ErrorKind, IsTerminal};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use clap::{Parser, Subcommand};
use n6k_fusion_core::memory::ServerMemory;
use n6k_fusion_crossing::event::Events;
use n6k_fusion_crossing::served::Served;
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

    /// Token that clients must present
    #[arg(long, value_name = "KEY", env = "N6K_FUSION_API_KEY", hide_env_values = true)]
    api_key: Option<String>,

    /// OIDC issuer whose JWTs clients must present; their claims are $name in perms.yml. `n6k-fusion oidc` finds what
    /// else it takes
    #[arg(long, value_name = "URL", env = "N6K_FUSION_OIDC_ISSUER_URL")]
    oidc_issuer_url: Option<String>,

    /// The aud claim of those JWTs
    #[arg(long, value_name = "AUD", env = "N6K_FUSION_OIDC_AUDIENCE")]
    oidc_audience: Option<String>,

    /// Public client that clients sign in with, told to those that ask
    #[arg(long, value_name = "ID", env = "N6K_FUSION_OIDC_CLIENT_ID")]
    oidc_client_id: Option<String>,

    /// Serve anyone who can reach the port
    #[arg(long)]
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

    /// Open everything as it would be to start, say what is wrong with it, and exit
    #[arg(long)]
    check: bool,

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
    },
    /// Find what it takes to sign in with an OIDC issuer: give its URL, and it says what to give next
    Oidc {
        /// The OIDC issuer's URL
        #[arg(long, value_name = "URL", env = "N6K_FUSION_OIDC_ISSUER_URL")]
        oidc_issuer_url: String,

        /// A public client of the issuer: with it, sign in and print the token's claims
        #[arg(long, value_name = "ID", env = "N6K_FUSION_OIDC_CLIENT_ID")]
        oidc_client_id: Option<String>,

        /// The audience the server is to be given: with it, check the token as the server would
        #[arg(long, value_name = "AUD", env = "N6K_FUSION_OIDC_AUDIENCE", requires = "oidc_client_id")]
        oidc_audience: Option<String>,

        /// Where browser sign-in comes back: a redirect URI the client allows, which reaches this machine; it is
        /// listened at in plain HTTP [default: http://127.0.0.1/_n6k/callback, on any port]
        #[arg(long, value_name = "URL", env = "N6K_FUSION_OIDC_REDIRECT_URI")]
        oidc_redirect_uri: Option<String>,

        /// With --perms: say which claims perms.yml reads, and which catalogs this user would be served
        #[arg(long, value_name = "FILE", env = "N6K_FUSION_CONNECTIONS", requires_all = ["perms", "oidc_client_id"])]
        connections: Option<PathBuf>,

        /// With --connections
        #[arg(long, value_name = "FILE", env = "N6K_FUSION_PERMS", requires = "connections")]
        perms: Option<PathBuf>,
    },
    /// Connect to a running server as a user, signing in as it says, and print the catalogs and tables it serves them
    Sql {
        /// The server, as n6k://host:port or n6ks://host:port
        #[arg(long, value_name = "URL")]
        server: String,

        /// For a server that takes an API key
        #[arg(long, value_name = "KEY", env = "N6K_FUSION_API_KEY", hide_env_values = true)]
        api_key: Option<String>,

        /// Where browser sign-in comes back, if device sign-in is refused [default: http://127.0.0.1/_n6k/callback]
        #[arg(long, value_name = "URL", env = "N6K_FUSION_OIDC_REDIRECT_URI")]
        oidc_redirect_uri: Option<String>,
    },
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
    let env_file = match dotenv {
        Ok(path) => {
            info!("read {}", path.display());
            path
        }
        Err(why) if why.not_found() => PathBuf::from(".env"),
        Err(why) => {
            error!(".env: {why}");
            return ExitCode::FAILURE;
        }
    };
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
            Some(Command::Inspect { connections }) => tokio::spawn(inspect(connections)).await,
            Some(Command::Sql { server, api_key, oidc_redirect_uri }) => {
                tokio::spawn(async move {
                    print!(
                        "{}",
                        sql::connected(&server, api_key.as_deref(), oidc_redirect_uri.as_deref(), &env_file).await?
                    );
                    Ok(())
                })
                .await
            }
            Some(Command::Oidc {
                oidc_issuer_url,
                oidc_client_id,
                oidc_audience,
                oidc_redirect_uri,
                connections,
                perms,
            }) => {
                let files = connections.zip(perms);
                let asked = (oidc_issuer_url, oidc_client_id, oidc_audience, oidc_redirect_uri);
                tokio::spawn(oidc(asked, files, env_file)).await
            }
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

async fn inspect(connections: PathBuf) -> Result<(), String> {
    let (described, problems) = catalogs::described(&config::load_connections(&connections)?).await;
    print!("{described}");
    if problems.is_empty() { Ok(()) } else { Err(problems.join("\n")) }
}

async fn oidc(
    (issuer, client, audience, redirect): (String, Option<String>, Option<String>, Option<String>),
    files: Option<(PathBuf, PathBuf)>,
    env_file: PathBuf,
) -> Result<(), String> {
    let Some(client) = client else {
        print!("{}", login::report(&issuer, redirect.as_deref()).await?);
        return Ok(());
    };
    let config = files.map(|(connections, perms)| config::load(&connections, &perms)).transpose()?;
    let (told, refusal) =
        login::signed_in(&issuer, &client, redirect.as_deref(), audience.as_deref(), config.as_ref(), &env_file)
            .await?;
    print!("{told}");
    match refusal {
        Some(why) => Err(format!("the server would refuse this token: {why}")),
        None => Ok(()),
    }
}

async fn run(flags: Flags) -> Result<(), String> {
    let (auth, origins) = (auth(&flags)?, origins(&flags)?);
    let knows_clients = matches!(auth, Auth::Oidc(_));
    let (Some(connections), Some(perms)) = (&flags.connections, &flags.perms) else {
        unreachable!("clap requires them without a command");
    };
    let config = config::load(connections, perms)?;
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

    let memory = ServerMemory::new((flags.memory_limit as usize) << 20, (flags.client_memory_limit as usize) << 20);
    let served = Arc::new(Served::within(memory, flags.idle_transaction_timeout, Events::default()));
    let (catalogs, mut failures) = Catalogs::start(Arc::clone(&served), opened)?;
    if matches!(auth, Auth::None) {
        warn!("--no-auth: anyone who can reach {at} is served");
    }

    let (close, mut closing) = watch::channel(false);
    let connected = Arc::new(AtomicUsize::new(0));
    let web = Web {
        host: Arc::new(Host { served, catalogs: Arc::clone(&catalogs), auth, closing: closing.clone() }),
        origins,
        max_connections: flags.max_connections,
        connected: Arc::clone(&connected),
        resource: resource(&flags),
    };
    let service = http::router(Arc::new(web)).into_make_service_with_connect_info::<SocketAddr>();
    let serving = axum::serve(listener, service).with_graceful_shutdown(async move {
        let _ = closing.wait_for(|closing| *closing).await;
    });
    let mut serving = tokio::spawn(async move { serving.await });
    info!("listening on {at}");
    for name in names {
        info!("attach with: ATTACH 'n6k://{}' AS {name} (TYPE n6k);", dialable(at));
    }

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
