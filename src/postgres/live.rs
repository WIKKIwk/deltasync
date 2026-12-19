use super::{Error, PgSource};
use crate::{Cursor, Feed, Frame, Retention};
use sqlx::{PgPool, postgres::PgListener};
use std::{collections::BTreeSet, sync::Arc, time::Duration};
use tokio::{
    sync::watch,
    task::JoinHandle,
    time::{Instant, sleep, timeout, timeout_at},
};

const READ_TIMEOUT: Duration = Duration::from_secs(30);
const BATCH_WINDOW: Duration = Duration::from_millis(10);

/// A failure retains the last valid snapshot but suspends live delivery.
#[derive(Clone, Debug)]
pub enum Status {
    Live,
    Recovering(Arc<Error>),
    Stopped,
}

struct ListenerTask(JoinHandle<()>);
impl Drop for ListenerTask {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// All clones, including mounted routes, share a single listener and snapshot.
#[derive(Clone)]
pub struct PgFeed {
    feed: Feed,
    status: watch::Receiver<Status>,
    _task: Arc<ListenerTask>,
}

// Empty and unknown payloads invalidate the whole view, even in a mixed batch.
fn collect_ids(payload: &str, ids: &mut BTreeSet<i64>) -> bool {
    if let Ok(id) = payload.parse::<i64>() {
        ids.insert(id);
        true
    } else if let Ok(pair) = serde_json::from_str::<[i64; 2]>(payload) {
        ids.extend(pair);
        true
    } else {
        false
    }
}

impl PgSource {
    /// Listen first, then load on that connection so no commit can slip
    /// between the initial read and subscription. Requires a Tokio runtime.
    pub async fn start(&self, pool: &PgPool) -> Result<PgFeed, Error> {
        self.start_with_retention(pool, Retention::default()).await
    }
    pub async fn start_with_retention(
        &self,
        pool: &PgPool,
        retention: Retention,
    ) -> Result<PgFeed, Error> {
        let (listener, rows) = self.open(pool).await?;
        let feed = Feed::with_retention(rows, retention)?;
        let (tx, status) = watch::channel(Status::Live);
        let source = self.clone();
        let writer = feed.clone();
        let pool = pool.clone();
        let task = tokio::spawn(async move {
            tokio::select! {
                _=pool.close_event()=>{},
                _=source.run(&pool,listener,writer,&tx)=>{},
            }
            tx.send_replace(Status::Stopped);
        });
        Ok(PgFeed {
            feed,
            status,
            _task: Arc::new(ListenerTask(task)),
        })
    }

    async fn open(&self, pool: &PgPool) -> Result<(PgListener, Vec<serde_json::Value>), Error> {
        timeout(READ_TIMEOUT, async {
            let mut listener = PgListener::connect_with(pool).await?;
            listener.eager_reconnect(false);
            listener.listen(&self.channel).await?;
            let rows = self.load(&mut listener).await?;
            Ok((listener, rows))
        })
        .await
        .map_err(|_| Error::Timeout)?
    }

    async fn follow(&self, mut listener: PgListener, feed: &Feed) -> Result<(), Error> {
        loop {
            // NOTIFY payloads are hints only. Bound both time and count so
            // continuous writes cannot postpone publication indefinitely.
            let first = listener.try_recv().await?.ok_or(Error::Disconnected)?;
            let mut ids = BTreeSet::new();
            let mut keyed = self.order.is_some() && collect_ids(first.payload(), &mut ids);
            let deadline = Instant::now() + BATCH_WINDOW;
            for _ in 1..128 {
                match timeout_at(deadline, listener.try_recv()).await {
                    Err(_) => break,
                    Ok(event) => {
                        let event = event?.ok_or(Error::Disconnected)?;
                        keyed = keyed && collect_ids(event.payload(), &mut ids);
                    }
                }
            }
            timeout(READ_TIMEOUT, async {
                if let Some(order) = self.order.as_ref().filter(|_| keyed) {
                    order.refresh(self, &mut listener, feed, &mut ids).await
                } else {
                    feed.publish(self.load(&mut listener).await?)?;
                    Ok::<_, Error>(())
                }
            })
            .await
            .map_err(|_| Error::Timeout)??;
        }
    }

    async fn run(
        &self,
        pool: &PgPool,
        mut listener: PgListener,
        feed: Feed,
        tx: &watch::Sender<Status>,
    ) {
        while let Err(error) = self.follow(listener, &feed).await {
            tx.send_replace(Status::Recovering(Arc::new(error)));
            let mut delay = Duration::from_millis(250);
            loop {
                sleep(delay).await;
                // LISTEN is not durable. Always replace the baseline after
                // reacquiring a connection, even if no further NOTIFY arrives.
                match self.open(pool).await.and_then(|(next, rows)| {
                    feed.publish(rows)?;
                    Ok(next)
                }) {
                    Ok(next) => {
                        listener = next;
                        tx.send_replace(Status::Live);
                        break;
                    }
                    Err(error) => {
                        tx.send_replace(Status::Recovering(Arc::new(error)));
                        delay = (delay * 2).min(Duration::from_secs(15));
                    }
                }
            }
        }
    }
}

impl PgFeed {
    /// The last valid view, even during recovery. Consult status for freshness.
    pub fn sync(&self, from: Option<Cursor>) -> Frame {
        self.feed.sync(from)
    }
    pub fn subscribe(&self) -> watch::Receiver<Cursor> {
        self.feed.subscribe()
    }
    pub fn status(&self) -> watch::Receiver<Status> {
        self.status.clone()
    }
}

#[cfg(feature = "axum")]
impl PgFeed {
    /// Mount behind the application's authorization middleware. The route owns
    /// a clone so a local variable going out of scope cannot stop the listener.
    pub fn route<S: Clone + Send + Sync + 'static>(&self) -> axum::routing::MethodRouter<S> {
        use axum::{extract::ws::WebSocketUpgrade, http::StatusCode, routing::get};
        let view = self.clone();
        get(move |upgrade: WebSocketUpgrade| async move {
            if !matches!(*view.status.borrow(), Status::Live) || view.status.has_changed().is_err()
            {
                return Err(StatusCode::SERVICE_UNAVAILABLE);
            }
            Ok(upgrade
                .max_message_size(4096)
                .on_upgrade(move |socket| view.serve(socket)))
        })
    }

    /// A database gap ends the socket. On reconnect, clients resume from
    /// their last cursor after the replacement SELECT has been validated.
    pub async fn serve(self, socket: axum::extract::ws::WebSocket) {
        let mut status = self.status();
        if !matches!(*status.borrow_and_update(), Status::Live) {
            return;
        }
        tokio::select! {
            biased;
            _=status.changed()=>{},
            _=self.feed.clone().serve(socket)=>{},
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::postgres::PgPoolOptions;

    #[tokio::test]
    async fn failed_bootstrap_does_not_publish_an_empty_view() {
        let pool = PgPoolOptions::new()
            .connect_lazy("postgres://localhost/deltasync_test")
            .unwrap();
        pool.close().await;
        let src = PgSource::new("parcels", "SELECT 'a' AS id").unwrap();
        assert!(matches!(
            src.start(&pool).await,
            Err(Error::Sql(sqlx::Error::PoolClosed))
        ));
    }
}

#[cfg(test)]
#[test]
fn keyed_notifications_include_old_keys_and_deduplicate() {
    let mut ids = BTreeSet::new();
    assert!(collect_ids("1", &mut ids));
    assert!(collect_ids("[1, 9223372036854775807]", &mut ids));
    assert_eq!(ids, BTreeSet::from([1, i64::MAX]));
    for payload in ["", "oops", "[1]", "[1,2,3]"] {
        assert!(!collect_ids(payload, &mut ids));
    }
}
