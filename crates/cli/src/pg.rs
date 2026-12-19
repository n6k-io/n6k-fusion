//! Postgres's wire protocol, for psql and its kind: simple queries, run by `Local::run` as Postgres runs them.

use std::fmt::{self, Debug};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use datafusion::arrow::array::Array;
use datafusion::arrow::datatypes::{DataType, Schema};
use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};
use futures::{Sink, SinkExt, stream};
use n6k_fusion_core::context::Context;
use n6k_fusion_core::write::Rows;
use n6k_fusion_crossing::error::LinkError;
use n6k_fusion_host_sql::{Local, Ran};
use pgwire::api::auth::driver::AuthOutcome;
use pgwire::api::auth::mechanism::{AuthMechanism, AuthState};
use pgwire::api::auth::sasl::oauth::{Oauth, OauthValidator, ValidatorModuleResult};
use pgwire::api::auth::sasl::{OAUTHBEARER_METHOD, SASLState};
use pgwire::api::auth::{
    AuthDriver, DefaultServerParameterProvider, StartupHandler, protocol_negotiation,
    save_startup_parameters_to_metadata,
};
use pgwire::api::query::{SimpleQueryHandler, send_execution_response, send_query_response, send_ready_for_query};
use pgwire::api::results::{DataRowEncoder, FieldFormat, FieldInfo, QueryResponse, Response, Tag};
use pgwire::api::{ClientInfo, ClientPortalStore, PgWireConnectionState, PgWireServerHandlers, Type};
use pgwire::error::{ErrorInfo, PgWireError, PgWireResult};
use pgwire::messages::response::{EmptyQueryResponse, NoticeResponse, TransactionStatus};
use pgwire::messages::simplequery::Query;
use pgwire::messages::startup::{Authentication, PasswordMessageFamily};
use pgwire::messages::{PgWireBackendMessage, PgWireFrontendMessage};
use tokio::net::TcpListener;
use tokio::runtime::Handle;
use tracing::info;

use crate::auth::{Auth, Refused};
use crate::http::Connected;
use crate::socket::Host;

/// What an OAUTHBEARER client is told to ask the issuer for.
const SCOPE: &str = "openid";

pub async fn serve(listener: TcpListener, host: Arc<Host>, connected: Arc<AtomicUsize>, max_connections: usize) {
    let handlers = Arc::new(Handlers {
        startup: Arc::new(Startup { host: Arc::clone(&host), driver: AuthDriver::new(Default::default()) }),
        queries: Arc::new(Queries),
    });
    let mut closing = host.closing.clone();
    loop {
        let (socket, peer) = tokio::select! {
            accepted = listener.accept() => match accepted {
                Ok(accepted) => accepted,
                Err(why) => {
                    info!("pg wire: {why}");
                    continue;
                }
            },
            _ = closing.wait_for(|closing| *closing) => return,
        };
        let others = connected.fetch_add(1, Ordering::SeqCst);
        let counted = Connected(Arc::clone(&connected));
        if max_connections > 0 && others >= max_connections {
            info!("{peer} refused: {others} are connected");
            continue;
        }
        let handlers = Arc::clone(&handlers);
        let mut closing = closing.clone();
        tokio::spawn(async move {
            let _counted = counted;
            tokio::select! {
                _ = pgwire::tokio::process_socket(socket, None, handlers) => {}
                _ = closing.wait_for(|closing| *closing) => {}
            }
            info!("{peer} disconnected");
        });
    }
}

struct Handlers {
    startup: Arc<Startup>,
    queries: Arc<Queries>,
}

impl PgWireServerHandlers for Handlers {
    fn simple_query_handler(&self) -> Arc<impl SimpleQueryHandler> {
        Arc::clone(&self.queries)
    }

    fn startup_handler(&self) -> Arc<impl StartupHandler> {
        Arc::clone(&self.startup)
    }
}

/// A connection's, once it has signed in.
struct Session(Local);

struct Startup {
    host: Arc<Host>,
    driver: AuthDriver<DefaultServerParameterProvider, Context>,
}

#[async_trait]
impl StartupHandler for Startup {
    async fn on_startup<C>(&self, client: &mut C, message: PgWireFrontendMessage) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let outcome = match message {
            PgWireFrontendMessage::Startup(ref startup) => {
                protocol_negotiation(client, startup).await?;
                save_startup_parameters_to_metadata(client, startup);
                let mechanism = Box::new(Mechanism { host: Arc::clone(&self.host), state: SASLState::OauthStateInit });
                self.driver.begin_authentication(client, mechanism).await
            }
            PgWireFrontendMessage::PasswordMessageFamily(message) => {
                self.driver.advance_authentication(client, message).await
            }
            _ => return Ok(()),
        };
        match outcome {
            Ok(AuthOutcome::InProgress) => Ok(()),
            Ok(AuthOutcome::Authenticated { identity, final_message }) => {
                let local = Local::new(Arc::clone(&self.host.served), identity.unwrap_or_default(), Handle::current());
                client.session_extensions().get_or_insert_with(|| Session(local));
                info!("{} connected by pg wire", client.socket_addr());
                self.driver.complete_authentication(client, final_message).await
            }
            Err(error) => {
                info!("{} refused: {error}", client.socket_addr());
                Err(error)
            }
        }
    }
}

/// Signs a client in as `Auth` says: with nothing, the API key as its password, or a token by OAUTHBEARER.
struct Mechanism {
    host: Arc<Host>,
    state: SASLState,
}

#[async_trait]
impl AuthMechanism<Context> for Mechanism {
    async fn begin(&mut self, _: &(dyn ClientInfo + Send + Sync)) -> PgWireResult<AuthState<Context>> {
        Ok(match &self.host.auth {
            Auth::None => AuthState::Ok { final_message: None, identity: Some(Context::default()) },
            Auth::ApiKey(_) => AuthState::InProgress(Authentication::CleartextPassword),
            Auth::Oidc(_) => AuthState::InProgress(Authentication::SASL(vec![OAUTHBEARER_METHOD.to_owned()])),
        })
    }

    async fn next(
        &mut self,
        client: &(dyn ClientInfo + Send + Sync),
        message: PasswordMessageFamily,
    ) -> PgWireResult<AuthState<Context>> {
        let Some(issuer) = self.host.auth.issuer() else {
            let password = message.into_password()?.password;
            return Ok(match known(&self.host.auth, &password, client).await {
                Some(context) => AuthState::Ok { final_message: None, identity: Some(context) },
                None => AuthState::Failed(PgWireError::InvalidPassword("unauthorized".to_owned())),
            });
        };
        let verifier = Arc::new(Verifier { host: Arc::clone(&self.host), known: Mutex::default() });
        let oauth = Oauth::new(issuer.to_owned(), SCOPE.to_owned(), Arc::clone(&verifier) as _);
        let (answer, state) = oauth.process_oauth_message(client, message, &self.state).await?;
        self.state = state;
        Ok(match answer {
            Some(answer) => AuthState::InProgress(answer),
            None => AuthState::Ok { final_message: None, identity: verifier.known.lock().expect("unpoisoned").take() },
        })
    }
}

/// Who the client is by `token`, if anyone.
async fn known(auth: &Auth, token: &str, client: &(dyn ClientInfo + Send + Sync)) -> Option<Context> {
    match auth.context(token).await {
        Ok(context) => Some(context),
        Err(Refused::Unauthorized(why)) => {
            info!("{} refused: unauthorized: {why}", client.socket_addr());
            None
        }
        Err(Refused::Broken) => None,
    }
}

/// Keeps who the token is of, for the mechanism to give the session.
struct Verifier {
    host: Arc<Host>,
    known: Mutex<Option<Context>>,
}

impl Debug for Verifier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Verifier")
    }
}

#[async_trait]
impl OauthValidator for Verifier {
    async fn validate(&self, token: &str, _: &str, _: &str, _: &str) -> PgWireResult<ValidatorModuleResult> {
        let context = match self.host.auth.context(token).await {
            Ok(context) => Some(context),
            Err(Refused::Unauthorized(why)) => {
                info!("refused: unauthorized: {why}");
                None
            }
            Err(Refused::Broken) => None,
        };
        let authorized = context.is_some();
        *self.known.lock().expect("unpoisoned") = context;
        Ok(ValidatorModuleResult { authorized, authn_id: None, metadata: None })
    }
}

struct Queries;

#[async_trait]
impl SimpleQueryHandler for Queries {
    /// Outside BEGIN, a query is a transaction of its own: committed at its end, or rolled back at an error.
    async fn on_query<C>(&self, client: &mut C, query: Query) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        if !matches!(client.state(), PgWireConnectionState::ReadyForQuery) {
            return Err(PgWireError::NotReadyForQuery);
        }
        let Some(session) = client.session_extensions().get::<Session>() else {
            return Err(PgWireError::NotReadyForQuery);
        };
        let local = &session.0;
        client.set_state(PgWireConnectionState::QueryInProgress);
        let mut block = client.transaction_status() != TransactionStatus::Idle;
        let mut status = client.transaction_status();
        if query.query.split(';').all(|part| part.trim().is_empty()) {
            client.feed(PgWireBackendMessage::EmptyQueryResponse(EmptyQueryResponse::new())).await?;
        } else {
            let script = local.run(&query.query).await;
            for ran in script.ran {
                let tag = match ran {
                    Ran::Rows(rows) => {
                        send_query_response(client, response(rows)?, true).await?;
                        continue;
                    }
                    Ran::Written { verb, count } => {
                        let tag = if verb == "insert" { "INSERT 0" } else { &verb.to_ascii_uppercase() };
                        Tag::new(tag).with_rows(count as usize)
                    }
                    Ran::Began => {
                        if block {
                            let warning = ErrorInfo::new(
                                "WARNING".to_owned(),
                                "25001".to_owned(),
                                "there is already a transaction in progress".to_owned(),
                            );
                            client.feed(PgWireBackendMessage::NoticeResponse(NoticeResponse::from(warning))).await?;
                        }
                        block = true;
                        Tag::new("BEGIN")
                    }
                    Ran::Committed => {
                        block = false;
                        Tag::new("COMMIT")
                    }
                    Ran::RolledBack => {
                        block = false;
                        Tag::new("ROLLBACK")
                    }
                };
                send_execution_response(client, tag).await?;
            }
            let error = match script.error {
                Some(error) if block => {
                    status = TransactionStatus::Error;
                    Some(error)
                }
                Some(error) => {
                    local.rollback().await;
                    status = TransactionStatus::Idle;
                    Some(error)
                }
                None if block => {
                    status = TransactionStatus::Transaction;
                    None
                }
                None => {
                    status = TransactionStatus::Idle;
                    local.commit().await.err()
                }
            };
            if let Some(error) = error {
                client.feed(PgWireBackendMessage::ErrorResponse(errored(&error).into())).await?;
            }
        }
        client.set_state(PgWireConnectionState::ReadyForQuery);
        client.set_transaction_status(status);
        send_ready_for_query(client, status).await
    }

    async fn do_query<C>(&self, _: &mut C, _: &str) -> PgWireResult<Vec<Response>>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        unreachable!("on_query runs each query")
    }
}

fn errored(error: &LinkError) -> ErrorInfo {
    let code = match error.exception_type {
        "Permission" => "42501",
        "Not implemented" => "0A000",
        _ if error.message.contains("rolled back") => "25P02",
        _ => "XX000",
    };
    ErrorInfo::new("ERROR".to_owned(), code.to_owned(), error.message.clone())
}

fn pg_type(data_type: &DataType) -> Type {
    match data_type {
        DataType::Boolean => Type::BOOL,
        DataType::Int8 | DataType::Int16 | DataType::UInt8 => Type::INT2,
        DataType::Int32 | DataType::UInt16 => Type::INT4,
        DataType::Int64 | DataType::UInt32 => Type::INT8,
        DataType::UInt64 | DataType::Decimal32(..) | DataType::Decimal64(..) => Type::NUMERIC,
        DataType::Decimal128(..) | DataType::Decimal256(..) => Type::NUMERIC,
        DataType::Float16 | DataType::Float32 => Type::FLOAT4,
        DataType::Float64 => Type::FLOAT8,
        DataType::Date32 | DataType::Date64 => Type::DATE,
        DataType::Time32(_) | DataType::Time64(_) => Type::TIME,
        DataType::Timestamp(_, None) => Type::TIMESTAMP,
        DataType::Timestamp(_, Some(_)) => Type::TIMESTAMPTZ,
        DataType::Interval(_) | DataType::Duration(_) => Type::INTERVAL,
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView | DataType::FixedSizeBinary(_) => Type::BYTEA,
        _ => Type::TEXT,
    }
}

/// In Postgres's text format: what psql shows.
fn response(rows: Rows) -> PgWireResult<QueryResponse> {
    let fields = Arc::new(fields(&rows.schema));
    let options = FormatOptions::new().with_null("");
    let mut encoder = DataRowEncoder::new(Arc::clone(&fields));
    let mut encoded = Vec::new();
    for batch in &rows.batches {
        let columns = batch.columns();
        let formatters = columns
            .iter()
            .map(|column| ArrayFormatter::try_new(column.as_ref(), &options))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| PgWireError::ApiError(Box::new(e)))?;
        for row in 0..batch.num_rows() {
            for (column, formatter) in columns.iter().zip(&formatters) {
                let text = match column.data_type() {
                    _ if column.is_null(row) => None,
                    DataType::Boolean => {
                        Some(formatter.value(row).to_string().replace("true", "t").replace("false", "f"))
                    }
                    _ => Some(formatter.value(row).to_string()),
                };
                encoder.encode_field(&text)?;
            }
            encoded.push(Ok(encoder.take_row()));
        }
    }
    Ok(QueryResponse::new(fields, stream::iter(encoded)))
}

fn fields(schema: &Schema) -> Vec<FieldInfo> {
    let field = |f: &Arc<_>| {
        let f: &datafusion::arrow::datatypes::Field = f;
        FieldInfo::new(f.name().clone(), None, None, pg_type(f.data_type()), FieldFormat::Text)
    };
    schema.fields().iter().map(field).collect()
}
