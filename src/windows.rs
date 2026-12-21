//! Independently resumable, named views over one authorized WebSocket.
use crate::{Cursor, DeltaUpgrade, Feed, socket::send, transport::Transport};
use axum::{
    extract::ws::{Message, WebSocket},
    routing::{MethodRouter, get},
};
use futures_util::{FutureExt, Stream, stream};
use serde::Deserialize;
use std::{collections::HashMap, future::poll_fn, pin::Pin, sync::Arc, task::Poll, time::Duration};
use tokio::{
    sync::watch,
    time::{Instant, interval_at, timeout},
};

/// One source retained by the window registry, shared by all its sockets.
#[derive(Clone)]
pub enum WindowFeed {
    Memory(Feed),
    #[cfg(feature = "postgres")]
    Postgres(crate::postgres::PgFeed),
}
impl From<Feed> for WindowFeed {
    fn from(feed: Feed) -> Self {
        Self::Memory(feed)
    }
}
#[cfg(feature = "postgres")]
impl From<crate::postgres::PgFeed> for WindowFeed {
    fn from(feed: crate::postgres::PgFeed) -> Self {
        Self::Postgres(feed)
    }
}

/// A window registration failed. Existing registrations are unchanged.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum WindowRegistrationError {
    /// The name is blank or longer than 128 UTF-8 bytes.
    InvalidName,
    /// The exact name is already registered.
    DuplicateName,
}

impl std::fmt::Display for WindowRegistrationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::InvalidName => "expected a 1–128 byte window name",
            Self::DuplicateName => "duplicate window",
        })
    }
}

impl std::error::Error for WindowRegistrationError {}

/// A server-defined allowlist. Every socket can read every registered view.
/// Authorize before upgrade and use a separate registry for each scope.
#[derive(Default, Clone)]
pub struct Windows {
    sources: Arc<HashMap<String, WindowFeed>>,
}

const LIMIT: usize = 32;
const RESUME_PROTOCOL: &str = "deltasync.resume.v1";
#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum Op {
    Open,
    Close,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Command {
    v: u8,
    id: u32,
    op: Op,
    window: Option<String>,
    cursor: Option<Cursor>,
    #[serde(default)]
    set_many: bool,
}

// The subprotocol fixes the version and operation. Encode just the
// varying fields so two common resumes fit the original read buffer.
#[derive(Deserialize)]
struct Resume(u32, String, [u32; 4], u64, bool);

impl Resume {
    fn open(self) -> Command {
        let Self(id, name, epoch, rev, set_many) = self;
        Command {
            v: 1,
            id,
            op: Op::Open,
            window: Some(name),
            cursor: Some(Cursor { epoch, rev }),
            set_many,
        }
    }
}

impl Command {
    fn resume_after(&self, last: u32) -> bool {
        self.v == 1
            && self.id > last
            && matches!(self.op, Op::Open)
            && self.window.is_some()
            && self.cursor.is_some()
    }
}

struct Active<'a> {
    id: u32,
    name: &'a str,
    feed: &'a Feed,
    cursor: Option<Cursor>,
    set_many: bool,
    updates: Updates,
}

type Updates = Pin<Box<dyn Stream<Item = Cursor> + Send>>;

fn updates(changes: watch::Receiver<Cursor>) -> impl Stream<Item = Cursor> + Send {
    stream::unfold(changes, |mut changes| async move {
        changes.changed().await.ok()?;
        let cursor = *changes.borrow_and_update();
        Some((cursor, changes))
    })
}

#[cfg(feature = "postgres")]
fn live_updates(
    changes: watch::Receiver<Cursor>,
    mut status: watch::Receiver<crate::postgres::Status>,
) -> Option<Updates> {
    use futures_util::StreamExt;
    if !matches!(*status.borrow_and_update(), crate::postgres::Status::Live)
        || !matches!(status.has_changed(), Ok(false))
    {
        return None;
    }
    // Keep one health wait registered for the subscription's lifetime.
    // The guard stays at the admitted version, so even a full recovery
    // between polls invalidates this subscription before yielding data.
    let guard = status.clone();
    let live = updates(changes)
        .take_until(async move {
            let _ = status.changed().await;
        })
        .take_while(move |_| std::future::ready(matches!(guard.has_changed(), Ok(false))));
    Some(Box::pin(live))
}

impl<'a> Active<'a> {
    fn new(source: &'a WindowFeed, name: &'a str, cmd: Command) -> Option<Self> {
        let feed = match source {
            WindowFeed::Memory(feed) => feed,
            #[cfg(feature = "postgres")]
            WindowFeed::Postgres(pg) => &pg.feed,
        };
        let changes = feed.subscribe();
        let updates: Updates = match source {
            WindowFeed::Memory(_) => Box::pin(updates(changes)),
            #[cfg(feature = "postgres")]
            WindowFeed::Postgres(pg) => live_updates(changes, pg.status())?,
        };
        Some(Self {
            id: cmd.id,
            name,
            feed,
            cursor: cmd.cursor,
            set_many: cmd.set_many,
            updates,
        })
    }
}

// Start each pass in fair order. Only after every window was pending
// may the last served window (at the back) get the first poll on wake.
// A queued neighbor therefore gets its turn even under sustained traffic.
async fn ready(active: &mut [Active<'_>]) -> (usize, Option<Cursor>) {
    let mut parked = false;
    poll_fn(|cx| {
        let mut slots = active.iter_mut().enumerate();
        if parked
            && let Some((i, slot)) = slots.next_back()
            && let Poll::Ready(cursor) = slot.updates.as_mut().poll_next(cx)
        {
            return Poll::Ready((i, cursor));
        }
        for (i, slot) in slots {
            if let Poll::Ready(cursor) = slot.updates.as_mut().poll_next(cx) {
                return Poll::Ready((i, cursor));
            }
        }
        parked = true;
        Poll::Pending
    })
    .await
}

async fn reply(socket: &mut Transport, id: u32, body: &str) -> bool {
    send(socket, Message::Text(format!("{id}\n{body}").into())).await
}

impl Windows {
    pub fn new() -> Self {
        Self::default()
    }

    /// Register a fixed feed. Use [Self::try_register] for dynamic configuration.
    ///
    /// # Panics
    /// Panics on a blank, oversized or duplicate name.
    pub fn with(mut self, name: impl Into<String>, feed: impl Into<WindowFeed>) -> Self {
        self.try_register(name, feed)
            .unwrap_or_else(|error| panic!("{error}"));
        self
    }

    /// Add a feed without replacing existing entries. Names are case sensitive
    /// and are stored verbatim. Previously cloned registries remain unchanged.
    pub fn try_register(
        &mut self,
        name: impl Into<String>,
        feed: impl Into<WindowFeed>,
    ) -> Result<(), WindowRegistrationError> {
        use std::collections::hash_map::Entry;
        let name = name.into();
        if name.trim().is_empty() || name.len() > 128 {
            return Err(WindowRegistrationError::InvalidName);
        }
        match Arc::make_mut(&mut self.sources).entry(name) {
            Entry::Occupied(_) => Err(WindowRegistrationError::DuplicateName),
            Entry::Vacant(slot) => {
                slot.insert(feed.into());
                Ok(())
            }
        }
    }

    /// Mount behind the application's authorization middleware.
    pub fn route<S: Clone + Send + Sync + 'static>(&self) -> MethodRouter<S> {
        let windows = self.clone();
        get(move |upgrade: DeltaUpgrade| async move { windows.upgrade(upgrade) })
    }

    /// Upgrade after selecting an authorized registry for this account.
    pub fn upgrade(self, upgrade: DeltaUpgrade) -> axum::response::Response {
        upgrade.start(Some(RESUME_PROTOCOL), move |socket| {
            self.serve_socket(socket)
        })
    }

    /// For per-account routing, build an authorized registry in the handler.
    pub async fn serve(self, socket: WebSocket) {
        self.serve_socket(Transport::Axum(socket)).await
    }

    async fn serve_socket(self, mut socket: Transport) {
        let mut active = Vec::<Active>::with_capacity(2);
        let mut last = 0;
        let Ok(Some(Ok(Message::Text(text)))) =
            timeout(Duration::from_secs(10), socket.recv()).await
        else {
            return;
        };
        // A negotiated first frame may contain exactly two warm opens.
        // Validate both headers before accepting either subscription.
        let (first, mut second) =
            if socket.protocol().is_some_and(|p| p == RESUME_PROTOCOL) && text.starts_with('[') {
                let Ok([a, b]) = serde_json::from_str::<[Resume; 2]>(&text) else {
                    return;
                };
                if a.0 == 0 || b.0 <= a.0 {
                    return;
                }
                (a.open(), Some(Box::new(b.open())))
            } else {
                let Ok(first) = serde_json::from_str::<Command>(&text) else {
                    return;
                };
                (first, None)
            };
        drop(text);
        let mut pending = Some(Ok(first));
        let period = Duration::from_secs(25);
        let first_ping = Instant::now() + period;
        let mut heartbeat = None;
        let mut awaiting_pong = false;
        loop {
            let command = if let Some(command) = pending.take() {
                pending = second.take().map(|c| Ok(*c));
                command
            } else {
                let heartbeat = heartbeat.get_or_insert_with(|| interval_at(first_ping, period));
                tokio::select! {
                    (i,update)=ready(&mut active), if !active.is_empty()=>{
                        let slot=&mut active[i];
                        if update.is_none(){
                            if !reply(&mut socket,slot.id,"!unavailable").await{return}
                            active.remove(i);
                            continue;
                        }
                        if update!=slot.cursor {
                            let (next,frame)=slot.feed.window_frame(slot.cursor,slot.set_many,slot.id);
                            if !send(&mut socket,Message::Text(frame)).await{return}
                            slot.cursor=Some(next);
                        }
                        active[i..].rotate_left(1);
                        continue;
                    }
                    inbound=socket.recv()=>match inbound {
                        Some(Ok(Message::Text(text)))=>serde_json::from_str::<Command>(&text),
                        Some(Ok(Message::Pong(_)))=>{awaiting_pong=false;continue;}
                        Some(Ok(Message::Ping(_)))=>continue,
                        _=>return,
                    },
                    _=heartbeat.tick()=>{
                        if awaiting_pong || !send(&mut socket,Message::Ping(Default::default())).await {return}
                        awaiting_pong=true;
                        continue;
                    }
                }
            };
            let Ok(cmd) = command else {
                return;
            };
            if cmd.v != 1 || cmd.id == 0 {
                return;
            }
            let id = cmd.id;
            match cmd.op {
                Op::Close => {
                    active.retain(|s| s.id != id);
                }
                Op::Open => {
                    // Never reuse a tag: late replies cannot enter a reopened view.
                    if id <= last {
                        return;
                    }
                    let initial = last == 0;
                    last = id;
                    let Some(name) = cmd.window.as_deref() else {
                        return;
                    };
                    let Some((name, source)) = self.sources.get_key_value(name) else {
                        if !reply(&mut socket, id, "!denied").await {
                            return;
                        }
                        continue;
                    };
                    if active.len() >= LIMIT || active.iter().any(|s| s.name == name) {
                        if !reply(&mut socket, id, "!busy").await {
                            return;
                        }
                        continue;
                    }
                    let Some(mut slot) = Active::new(source, name, cmd) else {
                        if !reply(&mut socket, id, "!unavailable").await {
                            return;
                        }
                        continue;
                    };
                    let (next, frame) = slot.feed.window_frame(slot.cursor, slot.set_many, id);
                    // Only combine an empty first resume with a second open
                    // already available. Never wait for another command.
                    if initial && pending.is_none() && slot.cursor == Some(next) {
                        match socket.recv().now_or_never() {
                            Some(Some(Ok(Message::Text(text)))) => {
                                pending = Some(serde_json::from_str(&text));
                            }
                            Some(Some(Ok(Message::Pong(_)))) => awaiting_pong = false,
                            None | Some(Some(Ok(Message::Ping(_)))) => {}
                            _ => return,
                        }
                    }
                    if slot.cursor == Some(next)
                        && matches!(&pending, Some(Ok(command)) if command.resume_after(last))
                    {
                        // Every valid open sends a response, including a
                        // denial. That send flushes both distinct frames.
                        if !matches!(
                            timeout(
                                Duration::from_secs(15),
                                socket.write(Message::Text(frame), true)
                            )
                            .await,
                            Ok(Ok(()))
                        ) {
                            return;
                        }
                    } else if !send(&mut socket, Message::Text(frame)).await {
                        return;
                    }
                    slot.cursor = Some(next);
                    active.push(slot);
                }
            }
        }
    }
}

#[cfg(all(test, feature = "postgres"))]
#[tokio::test]
async fn a_health_gap_invalidates_ready_data_even_after_recovery() {
    use crate::postgres::Status;
    use futures_util::StreamExt;
    let feed = Feed::new(vec![]).unwrap();
    let (health, status) = watch::channel(Status::Live);
    let mut window = live_updates(feed.subscribe(), status.clone()).unwrap();
    for n in 0..8 {
        let next = feed
            .publish(vec![serde_json::json!({"id":"a","n":n})])
            .unwrap();
        assert_eq!(window.next().await, Some(next));
    }
    health.send_replace(Status::Stopped);
    assert!(live_updates(feed.subscribe(), status.clone()).is_none());
    health.send_replace(Status::Live);
    feed.publish(vec![]).unwrap();
    assert_eq!(window.next().await, None);
    let mut reopened = live_updates(feed.subscribe(), status).unwrap();
    drop(health);
    assert_eq!(reopened.next().await, None);
}

#[cfg(test)]
#[tokio::test]
async fn wake_hint_cannot_starve_a_queued_neighbor() {
    let left = Feed::new(vec![]).unwrap();
    let right = Feed::new(vec![]).unwrap();
    let sources = [
        WindowFeed::Memory(left.clone()),
        WindowFeed::Memory(right.clone()),
    ];
    let mut active: Vec<_> = sources
        .iter()
        .enumerate()
        .map(|(i, source)| {
            Active::new(
                source,
                ["left", "right"][i],
                Command {
                    id: i as u32 + 1,
                    v: 1,
                    op: Op::Open,
                    window: None,
                    cursor: None,
                    set_many: false,
                },
            )
            .unwrap()
        })
        .collect();
    let rows = || vec![serde_json::json!({"id":"1"})];
    let first = {
        let mut wake = std::pin::pin!(ready(&mut active));
        assert!(futures_util::poll!(&mut wake).is_pending());
        left.publish(rows()).unwrap();
        let right_cursor = right.publish(rows()).unwrap();
        let event = wake.await;
        assert_eq!(event, (1, Some(right_cursor)));
        event.0
    };
    active[first..].rotate_left(1);
    let next = right.publish(vec![]).unwrap();
    assert_eq!(ready(&mut active).await, (0, Some(left.sync(None).cursor)));
    active.rotate_left(1);
    assert_eq!(ready(&mut active).await, (0, Some(next)));
}
