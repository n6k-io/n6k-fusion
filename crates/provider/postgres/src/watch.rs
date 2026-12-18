//! Hears from Postgres that its schema has changed, by way of an event trigger its owner has made.

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use datafusion::error::DataFusionError;
use futures::future::poll_fn;
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};
use tokio::time::{sleep, timeout};
use tokio_postgres::{AsyncMessage, Client};

use crate::connector::{Connector, postgres_error, with_causes};

pub const CHANNEL: &str = "n6k_schema";

impl Listening {
    async fn ensure_trigger(&self) -> Result<(), WatchError> {
        let found = self.client.query(TRIGGERS, &[&CHANNEL]).await;
        let found = found.map_err(|e| WatchError::Lost(postgres_error(e).to_string()))?;
        if found.iter().any(|row| ["O", "A"].contains(&row.get::<_, &str>(1))) {
            return Ok(());
        }
        Err(found.first().map_or(WatchError::NoTrigger, |row| WatchError::Disabled(row.get(0))))
    }
}

/// Makes what `PostgresDatabase::changes` needs.
pub const TRIGGER: &str = "\
CREATE FUNCTION n6k_notify() RETURNS event_trigger LANGUAGE plpgsql
  AS $$ BEGIN PERFORM pg_notify('n6k_schema', ''); END $$;
CREATE EVENT TRIGGER n6k_ddl ON ddl_command_end EXECUTE FUNCTION n6k_notify();";

/// Those that would notify, with whether each fires (`O` or `A`).
const TRIGGERS: &str = "
SELECT e.evtname::text, e.evtenabled::text
FROM pg_catalog.pg_event_trigger e JOIN pg_catalog.pg_proc p ON p.oid = e.evtfoid
WHERE e.evtevent = 'ddl_command_end' AND e.evttags IS NULL AND strpos(p.prosrc, $1) > 0";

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
    #[error("the event trigger {0:?} that notifies {CHANNEL:?} is disabled")]
    Disabled(String),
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
    /// An error is the last.
    payloads: UnboundedReceiver<Result<String, String>>,
    client: Client,
}

pub struct Changes {
    connector: Arc<Connector>,
    listening: Option<Listening>,
    /// How often the trigger is looked for while listening: it can go without a word.
    checks: Duration,
    /// Whether the last error was told outside an outage. One told in an outage was the outage's.
    told: bool,
}

async fn listen(connector: &Connector) -> Result<Listening, WatchError> {
    let (client, mut connection) = connector.listening("n6k-fusion schema changes").await?;
    let (sender, payloads) = unbounded_channel();
    tokio::spawn(async move {
        loop {
            match poll_fn(|cx| connection.poll_message(cx)).await {
                Some(Ok(AsyncMessage::Notification(notification))) => {
                    if sender.send(Ok(notification.payload().to_owned())).is_err() {
                        return;
                    }
                }
                Some(Ok(_)) => {}
                Some(Err(error)) => return drop(sender.send(Err(with_causes(&error)))),
                None => return,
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
        let lost = |e: tokio_postgres::Error| WatchError::Lost(postgres_error(e).to_string());
        listening.ensure_trigger().await?;
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_nanos();
        let test = format!("{TEST}{now}");
        // From another connection: behind a pooler, this one may hear itself and no other.
        let other = connector.connect_pooled().await?;
        other.conn.execute("SELECT pg_catalog.pg_notify($1, $2)", &[&CHANNEL, &test]).await.map_err(lost)?;
        let arrives = async {
            while let Some(Ok(payload)) = listening.payloads.recv().await {
                if payload == test {
                    return true;
                }
            }
            false
        };
        if !timeout(TEST_ARRIVES, arrives).await.unwrap_or(false) {
            return Err(WatchError::NotHeard("a test was sent, and not received".to_owned()));
        }
        Ok(Self { connector, listening: Some(listening), checks: LONGEST_WAIT, told: false })
    }

    #[must_use]
    pub fn checking_every(self, checks: Duration) -> Self {
        Self { checks, ..self }
    }

    /// Waits until the schema has changed, or may have while no one listened. An error says why no one does; the next
    /// call waits until someone does again.
    pub async fn next(&mut self) -> Result<(), WatchError> {
        let Some(listening) = &mut self.listening else {
            let mut wait = FIRST_WAIT;
            let mut said = String::new();
            loop {
                let listening = match listen(&self.connector).await {
                    Ok(listening) => listening.ensure_trigger().await.map(|()| listening),
                    Err(why) => Err(why),
                };
                match listening {
                    Ok(listening) => {
                        self.listening = Some(listening);
                        self.told = false;
                        return Ok(());
                    }
                    // The connector tells of that.
                    Err(_) if self.connector.outage.down().is_some() => {}
                    Err(why) if !self.told => {
                        self.told = true;
                        return Err(why);
                    }
                    Err(why) => {
                        let why = why.to_string();
                        if why != said {
                            log::error!(target: "n6k_fusion", "schema changes are not heard, and will be tried again: {why}");
                            said = why;
                        }
                    }
                }
                sleep(wait).await;
                wait = (wait * 2).min(LONGEST_WAIT);
            }
        };
        let mut why = "it was closed".to_owned();
        let deaf = loop {
            let payload = tokio::select! {
                payload = listening.payloads.recv() => payload,
                () = sleep(self.checks) => match listening.ensure_trigger().await {
                    Ok(()) => continue,
                    Err(error) => break error,
                },
            };
            match payload {
                None => {
                    break WatchError::Lost(format!("the connection that listens for schema changes was lost: {why}"));
                }
                Some(Ok(payload)) if payload.starts_with(TEST) => {}
                Some(Ok(_)) => {
                    sleep(SETTLES).await;
                    while let Ok(Ok(_)) = listening.payloads.try_recv() {}
                    return Ok(());
                }
                Some(Err(error)) => why = error,
            }
        };
        self.listening = None;
        self.told = self.connector.outage.down().is_none();
        Err(deaf)
    }
}
