//! Whether what a database is kept in can be reached.

use std::sync::{Mutex, MutexGuard};
use std::time::{Duration, Instant};

use datafusion::error::DataFusionError;

use crate::error::{ErrorKind, ProviderError};

#[derive(Clone, Debug)]
pub struct Down {
    pub since: Instant,
    /// For clients: it names no host and no user.
    pub told: String,
    /// For the log alone.
    pub why: String,
}

#[derive(Default)]
struct State {
    /// Whether it ever was: one that never was is for whoever opens it to tell of.
    reached: bool,
    down: Option<Down>,
}

pub struct Outage {
    /// In logs.
    of: String,
    state: Mutex<State>,
}

fn rounded(time: Duration) -> String {
    match time.as_secs() {
        seconds @ 0..60 => format!("{seconds}s"),
        seconds @ 60..3600 => format!("{}m", seconds / 60),
        seconds => format!("{}h", seconds / 3600),
    }
}

impl Outage {
    pub fn new(of: impl Into<String>) -> Self {
        Self { of: of.into(), state: Mutex::default() }
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().expect("outage lock poisoned")
    }

    pub fn down(&self) -> Option<Down> {
        self.state().down.clone()
    }

    /// It has begun, or goes on. What a client is to be told.
    pub fn begin(&self, told: impl Into<String>, why: String) -> DataFusionError {
        let (told, is_news) = {
            let mut state = self.state();
            let since = state.down.as_ref().map_or_else(Instant::now, |down| down.since);
            let is_news = state.reached && state.down.as_ref().is_none_or(|down| down.why != why);
            let down = Down { since, told: told.into(), why: why.clone() };
            let told = down.told();
            state.down = Some(down);
            (told, is_news)
        };
        if is_news {
            log::error!(target: "n6k_fusion", "{} is unavailable, and will be tried again: {why}", self.of);
        }
        ProviderError::of(ErrorKind::Down, told)
    }

    pub fn end(&self) {
        let ended = {
            let mut state = self.state();
            let was_reached = std::mem::replace(&mut state.reached, true);
            state.down.take().filter(|_| was_reached)
        };
        if let Some(down) = ended {
            log::info!(target: "n6k_fusion", "{} is available again, after {}", self.of, rounded(down.since.elapsed()));
        }
    }
}

impl Down {
    pub fn told(&self) -> String {
        let time = self.since.elapsed();
        match time.as_secs() {
            0 => format!("{} (retrying)", self.told),
            _ => format!("{} (down for {}, retrying)", self.told, rounded(time)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tells_for_how_long() {
        for (seconds, said) in [(5, "5s"), (59, "59s"), (150, "2m"), (7300, "2h")] {
            assert_eq!(rounded(Duration::from_secs(seconds)), said);
        }
    }

    #[test]
    fn goes_on_since_it_began() {
        let outage = Outage::new("x");
        let error = outage.begin("it cannot be reached", "host h refuses".to_owned()).to_string();
        assert!(error.contains("it cannot be reached (retrying)") && !error.contains("host h"), "{error}");
        let since = outage.down().unwrap().since;
        let _ = outage.begin("it cannot be reached", "another reason".to_owned());
        assert_eq!(outage.down().unwrap().since, since);
        outage.end();
        assert!(outage.down().is_none());
    }
}
