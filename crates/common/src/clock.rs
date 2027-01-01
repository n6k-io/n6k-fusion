//! How long a statement has been worked on, which may have a limit.

use std::future::{Future, poll_fn};
use std::pin::pin;
use std::sync::Mutex;
use std::task::Poll;
use std::time::Duration;

use n6k_fusion_protocol::provider::{Error, ErrorKind};
use tokio::sync::Notify;
use tokio::time::Instant;

#[derive(Debug, Default)]
struct Worked {
    /// How many parts of the statement are at work.
    parts: isize,
    /// How many wait for a place that others have: none of it counts meanwhile.
    queued: isize,
    /// Before `since`, which is when it last started to count.
    before: Duration,
    since: Option<Instant>,
}

impl Worked {
    fn time(&self) -> Duration {
        self.before + self.since.map_or(Duration::ZERO, |since| since.elapsed())
    }
}

/// Runs while any part of its statement is at work.
#[derive(Debug, Default)]
pub struct Clock {
    limit: Option<Duration>,
    worked: Mutex<Worked>,
    started: Notify,
}

/// Undone once it is dropped.
#[must_use]
pub struct Change<'a> {
    clock: &'a Clock,
    parts: isize,
    queued: isize,
}

impl Drop for Change<'_> {
    fn drop(&mut self) {
        self.clock.add(-self.parts, -self.queued);
    }
}

impl Clock {
    pub fn new(limit: Option<Duration>) -> Self {
        Self { limit, ..Self::default() }
    }

    fn add(&self, parts: isize, queued: isize) {
        let mut worked = self.worked.lock().expect("clock lock poisoned");
        worked.parts += parts;
        worked.queued += queued;
        match (worked.since, worked.parts > 0 && worked.queued == 0) {
            (None, true) => {
                worked.since = Some(Instant::now());
                self.started.notify_one();
            }
            (Some(_), false) => {
                worked.before = worked.time();
                worked.since = None;
            }
            _ => {}
        }
    }

    fn change(&self, parts: isize, queued: isize) -> Change<'_> {
        self.add(parts, queued);
        Change { clock: self, parts, queued }
    }

    /// While it lives, a part of the statement is at work.
    pub fn work(&self) -> Change<'_> {
        self.change(1, 0)
    }

    /// `client`, within `work`, waits for the client to do something, or for other work.
    pub async fn pause_for<F: Future>(&self, client: F) -> F::Output {
        let _paused = self.change(-1, 0);
        client.await
    }

    pub async fn queue_for<F: Future>(&self, place: F) -> F::Output {
        let _queued = self.change(0, 1);
        place.await
    }

    async fn reaches(&self, limit: Duration) {
        loop {
            let (time, runs) = {
                let worked = self.worked.lock().expect("clock lock poisoned");
                (worked.time(), worked.since.is_some())
            };
            match limit.checked_sub(time).filter(|left| !left.is_zero()) {
                None => return,
                Some(left) if runs => tokio::time::sleep(left).await,
                Some(_) => self.started.notified().await,
            }
        }
    }

    /// `work`, which is dropped once the clock reaches its limit.
    pub async fn run<F: Future>(&self, work: F) -> Result<F::Output, Error> {
        let _working = self.work();
        let Some(limit) = self.limit else {
            return Ok(work.await);
        };
        let (mut work, mut reached) = (pin!(work), pin!(self.reaches(limit)));
        poll_fn(|cx| {
            if let Poll::Ready(done) = work.as_mut().poll(cx) {
                return Poll::Ready(Ok(done));
            }
            let over = || Error::new(ErrorKind::Limited, format!("this ran for longer than the {limit:?} a query may"));
            reached.as_mut().poll(cx).map(|()| Err(over()))
        })
        .await
    }
}
