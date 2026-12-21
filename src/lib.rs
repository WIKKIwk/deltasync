//! Ordered JSON collections with bounded replay. Each Feed represents one
//! authorized view. Publish in commit order, never from an untrusted client.
pub mod patch;
#[cfg(feature = "postgres")]
pub mod postgres;
mod sequence;
mod snapshot;
#[cfg(feature = "axum")]
mod socket;
#[cfg(feature = "axum")]
pub use socket::websocket_upgrade;
#[cfg(feature = "axum")]
mod transport;
#[cfg(feature = "axum")]
pub use transport::DeltaUpgrade;
#[cfg(feature = "axum")]
mod windows;
#[cfg(feature = "axum")]
pub use windows::{WindowFeed, WindowRegistrationError, Windows};

use indexmap::IndexMap;
use serde::{Deserialize, Serialize};
use serde_json::{
    Value, json,
    value::{RawValue, to_raw_value},
};
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex, MutexGuard},
    time::{Duration, Instant},
};
use tokio::sync::watch;

/// Identifies one exact version of one feed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Cursor {
    epoch: [u32; 4],
    rev: u64,
}

#[derive(Clone, Copy)]
pub struct Retention {
    pub changes: usize,
    /// Maximum aggregate serialized change bytes, excluding the current view.
    pub bytes: usize,
    pub age: Duration,
}

impl Default for Retention {
    fn default() -> Self {
        Self {
            changes: 64,
            bytes: 256 * 1024,
            age: Duration::from_secs(90),
        }
    }
}

#[derive(Debug, PartialEq)]
pub struct InvalidRow(pub usize);
impl std::fmt::Display for InvalidRow {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "row {} must be an object with a unique, nonempty string id",
            self.0
        )
    }
}
impl std::error::Error for InvalidRow {}

#[derive(PartialEq)]
struct View {
    ids: Vec<String>,
    rows: IndexMap<String, Value>,
}

impl View {
    fn build(input: Vec<Value>) -> Result<Self, InvalidRow> {
        let mut ids = Vec::with_capacity(input.len());
        let mut rows = IndexMap::with_capacity(input.len());
        for (i, row) in input.into_iter().enumerate() {
            let id = row
                .get("id")
                .and_then(Value::as_str)
                .filter(|id| !id.is_empty())
                .ok_or(InvalidRow(i))?
                .to_owned();
            if rows.insert(id.clone(), row).is_some() {
                return Err(InvalidRow(i));
            }
            ids.push(id);
        }
        Ok(Self { ids, rows })
    }
    fn row_change(&self, change: &mut Value, id: &str, row: &Value) {
        let Some(old) = self.rows.get(id) else {
            change["add"][id] = row.clone();
            return;
        };
        if old == row {
            return;
        }
        for (field, value) in row.as_object().unwrap() {
            if old.get(field) != Some(value) {
                change["set"][id][field] = value.clone()
            }
        }
        let removed: Vec<_> = old
            .as_object()
            .unwrap()
            .keys()
            .filter(|k| row.get(*k).is_none())
            .collect();
        if !removed.is_empty() {
            change["unset"][id] = json!(removed)
        }
    }

    fn order_change(&self, change: &mut Value, ids: &[String]) {
        if self.ids != ids {
            if let Some(edit) = sequence::sequence_edit(&self.ids, ids) {
                change["edit"] = edit;
            } else {
                change["order"] = json!(ids);
            }
        }
    }

    fn change(&self, next: &Self) -> Value {
        let mut change = json!({});
        for (id, row) in &next.rows {
            self.row_change(&mut change, id, row);
        }
        let removed: Vec<_> = self
            .ids
            .iter()
            .filter(|id| !next.rows.contains_key(*id))
            .collect();
        if !removed.is_empty() {
            change["remove"] = json!(removed)
        }
        self.order_change(&mut change, &next.ids);
        change
    }
}

struct Entry {
    rev: u64,
    at: Instant,
    change: Box<RawValue>,
}
struct State {
    // The last keyed move already computed the next move's base hash.
    #[cfg(feature = "postgres")]
    order_hash: Option<String>,
    view: View,
    cursor: Cursor,
    snapshot: Option<snapshot::Snapshot>,
    #[cfg(feature = "axum")]
    socket_frame: Option<socket::CachedFrame>,
    #[cfg(feature = "axum")]
    many_frame: Option<axum::extract::ws::Utf8Bytes>,
    history: VecDeque<Entry>,
    bytes: usize,
    retention: Retention,
}

impl State {
    fn trim(&mut self) {
        while self.history.front().is_some_and(|e| {
            self.history.len() > self.retention.changes
                || self.bytes > self.retention.bytes
                || e.at.elapsed() >= self.retention.age
        }) {
            #[cfg(feature = "axum")]
            {
                self.socket_frame = None;
            }
            self.bytes -= self.history.pop_front().unwrap().change.get().len();
            #[cfg(feature = "axum")]
            if self.history.is_empty() {
                self.many_frame = None;
            }
        }
    }
}

/// A cheap clone shares the latest snapshot, history and notification channel.
#[derive(Clone)]
pub struct Feed {
    state: Arc<Mutex<State>>,
    updates: watch::Sender<Cursor>,
}

/// Send `text` as one UTF-8 message. Keep the cursor only after delivery.
pub struct Frame {
    pub cursor: Cursor,
    pub text: Arc<str>,
}

impl Feed {
    pub fn new(rows: Vec<Value>) -> Result<Self, InvalidRow> {
        Self::with_retention(rows, Retention::default())
    }
    pub fn with_retention(rows: Vec<Value>, retention: Retention) -> Result<Self, InvalidRow> {
        let cursor = Cursor {
            epoch: rand::random(),
            rev: 0,
        };
        let state = State {
            #[cfg(feature = "postgres")]
            order_hash: None,
            cursor,
            view: View::build(rows)?,
            snapshot: None,
            #[cfg(feature = "axum")]
            socket_frame: None,
            #[cfg(feature = "axum")]
            many_frame: None,
            history: VecDeque::new(),
            bytes: 0,
            retention,
        };
        Ok(Self {
            state: Arc::new(Mutex::new(state)),
            updates: watch::channel(cursor).0,
        })
    }

    /// Replace the ordered view. Invalid input leaves the previous view intact.
    /// Identical rows in identical order do not advance the cursor.
    pub fn publish(&self, rows: Vec<Value>) -> Result<Cursor, InvalidRow> {
        let next = View::build(rows)?;
        let mut state = self.state.lock().unwrap();
        if state.view == next {
            return Ok(state.cursor);
        }
        let change = state.view.change(&next);
        let State { view, snapshot, .. } = &mut *state;
        if let Some(snapshot) = snapshot {
            snapshot.before_replace(view, &change);
        }
        *view = next;
        #[cfg(feature = "postgres")]
        {
            state.order_hash = None;
        }
        Ok(self.record(state, change))
    }

    fn record(&self, mut state: MutexGuard<'_, State>, change: Value) -> Cursor {
        #[cfg(feature = "axum")]
        {
            state.socket_frame = None;
        }
        let State { view, snapshot, .. } = &mut *state;
        if let Some(snapshot) = snapshot {
            snapshot.invalidate(view, &change);
        }
        let encoded = to_raw_value(&change).unwrap();
        state.cursor.rev += 1;
        let cursor = state.cursor;
        let encoded_len = encoded.get().len();
        state.bytes += encoded_len;
        state.history.push_back(Entry {
            rev: cursor.rev,
            at: Instant::now(),
            change: encoded,
        });
        state.trim();
        #[cfg(feature = "axum")]
        {
            state.many_frame = if state.history.is_empty() {
                None
            } else {
                socket::shared_patch(cursor, &change, encoded_len)
            };
        }
        // Keep publications ordered by taking the watch write lock before
        // releasing the feed. Wake subscribers only after they can read it.
        self.updates.send_modify(move |latest| {
            *latest = cursor;
            drop(state);
        });
        cursor
    }

    /// Subscribe before taking the first frame. Coalesced notifications are
    /// safe: sync reads the complete gap or replaces the baseline.
    pub fn subscribe(&self) -> watch::Receiver<Cursor> {
        self.updates.subscribe()
    }

    pub fn sync(&self, from: Option<Cursor>) -> Frame {
        let mut state = self.state.lock().unwrap();
        let base = state.replay_base(from);
        state.frame(base)
    }
}

impl State {
    // Normalize unavailable cursors to a snapshot before consulting any cache.
    fn replay_base(&mut self, from: Option<Cursor>) -> Option<Cursor> {
        self.trim();
        let cursor = self.cursor;
        from.filter(|c| {
            c.epoch == cursor.epoch
                && c.rev <= cursor.rev
                && cursor.rev - c.rev <= self.history.len() as u64
        })
    }

    fn frame(&mut self, base: Option<Cursor>) -> Frame {
        let cursor = self.cursor;
        if let Some(base) = base {
            let changes: Vec<_> = self
                .history
                .iter()
                .filter(|e| e.rev > base.rev)
                .map(|e| e.change.as_ref())
                .collect();
            #[derive(Serialize)]
            struct Replay<'a> {
                v: u8,
                base: u64,
                cursor: Cursor,
                changes: Vec<&'a RawValue>,
            }
            let text = serde_json::to_string(&Replay {
                v: 1,
                base: base.rev,
                cursor,
                changes,
            })
            .unwrap();
            return Frame {
                cursor,
                text: text.into(),
            };
        }
        let State { snapshot, view, .. } = self;
        let text = snapshot::Snapshot::render(snapshot, view, cursor);
        Frame { cursor, text }
    }
}

#[cfg(test)]
mod wake_tests {
    use super::*;
    use std::{
        future::Future,
        sync::atomic::{AtomicBool, Ordering},
        task::{Context, Wake, Waker},
    };

    struct Reader {
        feed: Feed,
        ready: AtomicBool,
    }

    impl Wake for Reader {
        fn wake(self: Arc<Self>) {
            let state = self
                .feed
                .state
                .try_lock()
                .expect("subscriber woke while the feed was locked");
            assert_eq!(state.cursor.rev, 1);
            self.ready.store(true, Ordering::SeqCst);
        }
    }

    #[test]
    fn publication_unlocks_before_waking_readers() {
        let feed = Feed::new(vec![]).unwrap();
        let reader = Arc::new(Reader {
            feed: feed.clone(),
            ready: AtomicBool::new(false),
        });
        let waker = Waker::from(reader.clone());
        let mut cx = Context::from_waker(&waker);
        let mut rx = feed.subscribe();
        let mut changed = std::pin::pin!(rx.changed());
        assert!(changed.as_mut().poll(&mut cx).is_pending());
        feed.publish(vec![json!({"id":"x"})]).unwrap();
        assert!(reader.ready.load(Ordering::SeqCst));
        assert!(changed.as_mut().poll(&mut cx).is_ready());
    }

    #[test]
    fn simultaneous_publishers_leave_watch_at_the_latest_committed_revision() {
        let feed = Feed::new(vec![]).unwrap();
        let watch = feed.subscribe();
        std::thread::scope(|scope| {
            for writer in 0..4 {
                let feed = feed.clone();
                scope.spawn(move || {
                    for n in 0..64 {
                        feed.publish(vec![json!({"id":"x","writer":writer,"n":n})])
                            .unwrap();
                    }
                });
            }
        });
        let latest = feed.sync(None).cursor;
        assert_eq!(latest.rev, 256);
        assert_eq!(*watch.borrow(), latest);
    }
}
