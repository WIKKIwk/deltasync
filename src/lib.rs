//! Ordered JSON collections with bounded replay. Each Feed represents one
//! authorized view. Publish in commit order, never from an untrusted client.
pub mod patch;
#[cfg(feature = "postgres")]
pub mod postgres;
mod sequence;
#[cfg(feature = "axum")]
mod socket;

use serde::{Deserialize, Serialize};
use serde_json::{
    Value, json,
    value::{RawValue, to_raw_value},
};
use std::{
    collections::{BTreeMap, VecDeque},
    sync::{Arc, Mutex},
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
    rows: BTreeMap<String, Value>,
}

impl View {
    fn build(input: Vec<Value>) -> Result<Self, InvalidRow> {
        let mut ids = Vec::with_capacity(input.len());
        let mut rows = BTreeMap::new();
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

    fn change(&self, next: &Self) -> Box<RawValue> {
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
        to_raw_value(&change).unwrap()
    }
}

struct Entry {
    rev: u64,
    at: Instant,
    change: Box<RawValue>,
}
struct State {
    view: View,
    cursor: Cursor,
    snapshot: Option<Arc<str>>,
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
            self.bytes -= self.history.pop_front().unwrap().change.get().len();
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
            cursor,
            view: View::build(rows)?,
            snapshot: None,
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
        state.view = next;
        Ok(self.record(&mut state, change))
    }

    fn record(&self, state: &mut State, change: Box<RawValue>) -> Cursor {
        state.snapshot = None;
        state.cursor.rev += 1;
        let cursor = state.cursor;
        state.bytes += change.get().len();
        state.history.push_back(Entry {
            rev: cursor.rev,
            at: Instant::now(),
            change,
        });
        state.trim();
        self.updates.send_replace(cursor);
        cursor
    }

    /// Subscribe before taking the first frame. Coalesced notifications are
    /// safe: sync reads the complete gap or replaces the baseline.
    pub fn subscribe(&self) -> watch::Receiver<Cursor> {
        self.updates.subscribe()
    }

    pub fn sync(&self, from: Option<Cursor>) -> Frame {
        let mut state = self.state.lock().unwrap();
        state.trim();
        let cursor = state.cursor;
        if let Some(base) = from.filter(|c| {
            c.epoch == cursor.epoch
                && c.rev <= cursor.rev
                && cursor.rev - c.rev <= state.history.len() as u64
        }) {
            let changes: Vec<_> = state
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
        if let Some(text) = &state.snapshot {
            return Frame {
                cursor,
                text: text.clone(),
            };
        }
        let rows: Vec<_> = state
            .view
            .ids
            .iter()
            .map(|id| &state.view.rows[id])
            .collect();
        let text: Arc<str> = json!({"v":1,"cursor":cursor,"rows":rows})
            .to_string()
            .into();
        state.snapshot = Some(text.clone());
        Frame { cursor, text }
    }
}
