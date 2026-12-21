use super::{Error, PgSource};
use crate::{Cursor, Feed, Frame, Retention};
use sqlx::{
    Acquire, Connection, PgPool,
    postgres::{PgListener, PgNotification},
};
use std::{collections::BTreeSet, sync::Arc, time::Duration};
use tokio::{
    sync::watch,
    task::JoinHandle,
    time::{Instant, sleep, timeout, timeout_at},
};

const READ_TIMEOUT: Duration = Duration::from_secs(30);
const BATCH_WINDOW: Duration = Duration::from_millis(10);

// Tags determine grouping only. Never retain an XID or suppress a later
// notification: even an identical hint may belong to a subsequent commit.
fn tagged(payload: &str) -> Option<(u64, &str)> {
    let (xid, hint) = payload.strip_prefix("ds2:")?.split_once(':')?;
    let xid = xid.parse::<u64>().ok()?;
    (xid != 0).then_some((xid, hint))
}

struct Batch {
    kind: Option<super::id::Kind>,
    ids: BTreeSet<String>,
    bytes: usize,
}

impl Batch {
    fn add(&mut self, hint: &str) {
        // Once the batch cannot be represented safely, a single baseline
        // read covers the entire group, including any subsequent hints.
        if let Some(kind) = self.kind {
            self.bytes += hint.len();
            if self.bytes > 1024 * 1024
                || !kind.collect(hint, &mut self.ids)
                || self.ids.len() > 4096
            {
                self.kind = None;
                self.ids.clear();
            }
        }
    }
}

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
    pub(crate) feed: Feed,
    history_kind: Option<super::id::Kind>,
    status: watch::Receiver<Status>,
    _task: Arc<ListenerTask>,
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
        let mut source = self.clone();
        let (listener, rows) = source.open(pool).await?;
        let feed = Feed::with_retention(rows, retention)?;
        let (tx, status) = watch::channel(Status::Live);
        let history_kind = source
            .history_owner
            .as_ref()
            .and_then(|_| source.order.as_ref()?.kind);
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
            history_kind,
            status,
            _task: Arc::new(ListenerTask(task)),
        })
    }

    async fn open(&mut self, pool: &PgPool) -> Result<(PgListener, Vec<serde_json::Value>), Error> {
        timeout(READ_TIMEOUT, async {
            let mut listener = PgListener::connect_with(pool).await?;
            listener.eager_reconnect(false);
            listener.listen(&self.channel).await?;
            if let Some(order) = &mut self.order {
                let (kind, scalar) =
                    super::id::Kind::detect(&mut listener, &self.select, &self.params).await?;
                order.kind = Some(kind);
                if scalar {
                    let sql = order.baseline(&self.select, true)?;
                    let mut rows = sqlx::query_with(&sql, self.args.clone())
                        .try_map(super::scalar::decode)
                        .fetch_all(&mut listener)
                        .await?;
                    self.prepare_rows(&mut rows)?;
                    return Ok((listener, rows));
                }
            }
            let rows = self.load(&mut listener).await?;
            Ok((listener, rows))
        })
        .await
        .map_err(|_| Error::Timeout)?
    }

    async fn follow(&self, mut listener: PgListener, feed: &Feed) -> Result<(), Error> {
        let mut pending: Option<PgNotification> = None;
        loop {
            let first = match pending.take() {
                Some(next) => next,
                None => listener.try_recv().await?.ok_or(Error::Disconnected)?,
            };
            let mut batch = Batch {
                kind: self.order.as_ref().and_then(|o| o.kind),
                ids: BTreeSet::new(),
                bytes: 0,
            };
            if let Some((xid, hint)) = tagged(first.payload()) {
                batch.add(hint);
                // PostgreSQL delivers a committed transaction's NOTIFYs in
                // order. A protocol Sync on the same connection buffers its
                // remaining messages in SQLx before ReadyForQuery. No timer
                // or extra SELECT is needed, even above the old 128 cap.
                timeout(READ_TIMEOUT, async {
                    listener.acquire().await?.ping().await
                })
                .await
                .map_err(|_| Error::Timeout)??;
                while let Some(next) = listener.next_buffered() {
                    match tagged(next.payload()) {
                        Some((id, hint))
                            if id == xid && next.process_id() == first.process_id() =>
                        {
                            batch.add(hint);
                        }
                        _ => {
                            pending = Some(next);
                            break;
                        }
                    }
                }
            } else {
                // Preserve the bounded batching behavior for v1 and custom
                // publishers. Never consume the start of a tagged group.
                batch.add(first.payload());
                let deadline = Instant::now() + BATCH_WINDOW;
                for _ in 1..128 {
                    let Ok(event) = timeout_at(deadline, listener.try_recv()).await else {
                        break;
                    };
                    let next = event?.ok_or(Error::Disconnected)?;
                    if tagged(next.payload()).is_some() {
                        pending = Some(next);
                        break;
                    }
                    batch.add(next.payload());
                }
            }
            timeout(READ_TIMEOUT, async {
                if let Some(order) = self.order.as_ref().filter(|_| batch.kind.is_some()) {
                    order
                        .refresh(self, &mut listener, feed, &mut batch.ids)
                        .await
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
        mut self,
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
                // Keep the cold baseline query futures out of the running
                // listener's state while it waits for changes.
                match Box::pin(self.open(pool)).await.and_then(|(next, rows)| {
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
    /// Copy only one owner's last valid events and the corresponding feed
    /// cursor under the same lock. Absent owners and non-history feeds return
    /// None. Check status separately when freshness matters.
    pub fn history_for(
        &self,
        owner: impl std::fmt::Display,
    ) -> Option<(Cursor, Vec<serde_json::Value>)> {
        let id = self
            .history_kind?
            .normalize(&serde_json::Value::String(owner.to_string()))?;
        let state = self.feed.state.lock().unwrap();
        Some((
            state.cursor,
            state.view.rows.get(&id)?["history"].as_array()?.clone(),
        ))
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
        let view = Arc::new(self.clone());
        axum::routing::get(move |upgrade: crate::DeltaUpgrade| async move {
            view.start_upgrade(upgrade)
        })
    }

    /// Upgrade after authorization, rejecting clients during database recovery.
    pub fn upgrade(self, upgrade: crate::DeltaUpgrade) -> axum::response::Response {
        Arc::new(self).start_upgrade(upgrade)
    }

    fn start_upgrade(self: Arc<Self>, upgrade: crate::DeltaUpgrade) -> axum::response::Response {
        use axum::response::IntoResponse;
        if !matches!(*self.status.borrow(), Status::Live) || self.status.has_changed().is_err() {
            return axum::http::StatusCode::SERVICE_UNAVAILABLE.into_response();
        }
        upgrade.start(
            None,
            move |socket| async move { self.serve_live(socket).await },
        )
    }

    /// A database gap ends the socket. On reconnect, clients resume from
    /// their last cursor after the replacement SELECT has been validated.
    pub async fn serve(self, socket: axum::extract::ws::WebSocket) {
        self.serve_live(crate::transport::Transport::Axum(socket))
            .await
    }

    async fn serve_live(&self, socket: crate::transport::Transport) {
        let mut status = self.status();
        if !matches!(*status.borrow_and_update(), Status::Live) {
            return;
        }
        tokio::select! {
            biased;
            _=status.changed()=>{},
            _=self.feed.serve_socket(socket)=>{},
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::postgres::PgPoolOptions;

    #[test]
    fn tags_preserve_quoted_keys_and_reject_malformed_ids() {
        assert_eq!(tagged(r#"ds2:42:"a:b""#), Some((42, r#""a:b""#)));
        assert_eq!(tagged("ds2:42:"), Some((42, "")));
        for hint in ["ds2:0:", "ds2:-1:5", "ds2:1", "42", r#""ds2:1:2""#] {
            assert!(tagged(hint).is_none());
        }
    }

    #[test]
    fn broad_and_overflow_hints_force_one_complete_refresh() {
        for overflow in [false, true] {
            let mut batch = Batch {
                kind: Some(super::super::id::Kind::Integer),
                ids: BTreeSet::new(),
                bytes: 0,
            };
            if overflow {
                for i in 1..=4096 {
                    batch.add(&i.to_string());
                }
                assert_eq!(batch.ids.len(), 4096);
                batch.add("4097");
            } else {
                batch.add("1");
                batch.add("");
            }
            batch.add("2");
            assert!(batch.kind.is_none() && batch.ids.is_empty());
        }
    }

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
