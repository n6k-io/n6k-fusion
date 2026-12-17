//! Hears from Postgres that its schema has changed, by way of an event trigger its owner has made.

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use datafusion::error::DataFusionError;
use futures::future::poll_fn;
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};
use tokio::time::{sleep, timeout};
use tokio_postgres::{AsyncMessage, Client};

use crate::connector::Connector;

pub const CHANNEL: &str = "n6k_schema";

/// Makes what `PostgresDatabase::changes` needs.
pub const TRIGGER: &str = "\
CREATE FUNCTION n6k_notify() RETURNS event_trigger LANGUAGE plpgsql
  AS $$ BEGIN PERFORM pg_notify('n6k_schema', ''); END $$;
CREATE EVENT TRIGGER n6k_ddl ON ddl_command_end EXECUTE FUNCTION n6k_notify();";

const HAS_TRIGGER: &str = "
SELECT EXISTS (
  SELECT 1 FROM pg_catalog.pg_event_trigger e JOIN pg_catalog.pg_proc p ON p.oid = e.evtfoid
  WHERE e.evtevent = 'ddl_command_end' AND e.evtenabled IN ('O', 'A') AND e.evttags IS NULL
    AND strpos(p.prosrc, $1) > 0)";

/// A payload that starts so tells only that notifications arrive.
const TEST: &str = "n6k-fusion test ";
const TEST_ARRIVES: Duration = Duration::from_secs(5);
/// A migration is many commands, each of which may notify.
const SETTLES: Duration = Duration::from_millis(250);
const FIRST_WAIT: Duration = Duration::from_secs(1);
const LONGEST_WAIT: Duration = Duration::from_secs(30);

#[derive(Debug, thiserror::Error)]
pub enum WatchError {
    #[error("no event trigger notifies {CHANNEL:?}")]
    NoTrigger,
    /// As on a read replica, or behind a pooler that lends a connection for each transaction.
    #[error("notifications do not arrive: {0}")]
    NotHeard(String),
    #[error("{0}")]
    Lost(String),
}

impl From<DataFusionError> for WatchError {
    fn from(error: DataFusionError) -> Self {
        Self::Lost(error.to_string())
    }
}

struct Listening {
    payloads: UnboundedReceiver<String>,
    client: Client,
}

pub struct Changes {
    connector: Arc<Connector>,
    listening: Option<Listening>,
}

async fn listen(connector: &Connector) -> Result<Listening, WatchError> {
    let (client, mut connection) = connector.listening().await?;
    let (sender, payloads) = unbounded_channel();
    tokio::spawn(async move {
        while let Some(Ok(message)) = poll_fn(|cx| connection.poll_message(cx)).await {
            if let AsyncMessage::Notification(notification) = message
                && sender.send(notification.payload().to_owned()).is_err()
            {
                return;
            }
        }
    });
    client.batch_execute(&format!("LISTEN {CHANNEL}")).await.map_err(|e| match e.as_db_error() {
        Some(said) => WatchError::NotHeard(said.message().to_owned()),
        None => WatchError::Lost(e.to_string()),
    })?;
    Ok(Listening { payloads, client })
}

impl Changes {
    /// Fails where a change would go unheard.
    pub(crate) async fn of(connector: Arc<Connector>) -> Result<Self, WatchError> {
        let mut listening = listen(&connector).await?;
        let lost = |e: tokio_postgres::Error| WatchError::Lost(crate::connector::postgres_error(e).to_string());
        if !listening.client.query_one(HAS_TRIGGER, &[&CHANNEL]).await.map_err(lost)?.get::<_, bool>(0) {
            return Err(WatchError::NoTrigger);
        }
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_nanos();
        let test = format!("{TEST}{now}");
        // From another connection: behind a pooler, this one may hear itself and no other.
        let other = connector.connect_pooled().await?;
        other.conn.execute("SELECT pg_catalog.pg_notify($1, $2)", &[&CHANNEL, &test]).await.map_err(lost)?;
        let arrives = async {
            while let Some(payload) = listening.payloads.recv().await {
                if payload == test {
                    return true;
                }
            }
            false
        };
        if !timeout(TEST_ARRIVES, arrives).await.unwrap_or(false) {
            return Err(WatchError::NotHeard("a test was sent, and not received".to_owned()));
        }
        Ok(Self { connector, listening: Some(listening) })
    }

    /// Waits until the schema has changed, or may have while no one listened. An error says why no one does; the next
    /// call waits until someone does again.
    pub async fn next(&mut self) -> Result<(), WatchError> {
        let Some(listening) = &mut self.listening else {
            let mut wait = FIRST_WAIT;
            loop {
                if let Ok(listening) = listen(&self.connector).await {
                    self.listening = Some(listening);
                    return Ok(());
                }
                sleep(wait).await;
                wait = (wait * 2).min(LONGEST_WAIT);
            }
        };
        while let Some(payload) = listening.payloads.recv().await {
            if !payload.starts_with(TEST) {
                sleep(SETTLES).await;
                while listening.payloads.try_recv().is_ok() {}
                return Ok(());
            }
        }
        self.listening = None;
        Err(WatchError::Lost("the connection that listens for schema changes was lost".to_owned()))
    }
}
