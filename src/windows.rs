//! Independently resumable, named views over one authorized WebSocket.
use crate::{Cursor, Feed, socket::send, websocket_upgrade};
use axum::{
    extract::ws::{Message, WebSocket, WebSocketUpgrade},
    routing::{MethodRouter, get},
};
use futures_util::{Stream, stream};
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

/// A server-defined allowlist. Every socket can read every registered view.
/// Authorize before upgrade and use a separate registry for each scope.
#[derive(Default, Clone)]
pub struct Windows {
    sources: Arc<HashMap<String, WindowFeed>>,
}

const LIMIT: usize = 32;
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

struct Active<'a> {
    id: u32,
    name: String,
    feed: &'a Feed,
    cursor: Option<Cursor>,
    set_many: bool,
    updates: Pin<Box<dyn Stream<Item = Cursor> + Send>>,
}

// Each subscription owns one pinned stream. A change on another window,
// an incoming command or a heartbeat leaves its pending waits registered.
struct Signals {
    changes: watch::Receiver<Cursor>,
    #[cfg(feature = "postgres")]
    status: Option<watch::Receiver<crate::postgres::Status>>,
}

impl Signals {
    fn live(&self) -> bool {
        #[cfg(feature = "postgres")]
        if let Some(status) = &self.status {
            return matches!(status.has_changed(), Ok(false))
                && matches!(*status.borrow(), crate::postgres::Status::Live);
        }
        true
    }

    async fn next(mut self) -> Option<(Cursor, Self)> {
        #[cfg(feature = "postgres")]
        if let Some(status) = &mut self.status {
            tokio::select! {
                biased;
                _ = status.changed() => return None,
                ready = self.changes.changed() => ready.ok()?,
            }
        } else {
            self.changes.changed().await.ok()?;
        }
        #[cfg(not(feature = "postgres"))]
        self.changes.changed().await.ok()?;
        if !self.live() {
            return None;
        }
        let cursor = *self.changes.borrow_and_update();
        Some((cursor, self))
    }
}

impl<'a> Active<'a> {
    fn new(source: &'a WindowFeed, name: String, cmd: Command) -> Option<Self> {
        let feed = match source {
            WindowFeed::Memory(feed) => feed,
            #[cfg(feature = "postgres")]
            WindowFeed::Postgres(pg) => &pg.feed,
        };
        let signals = Signals {
            changes: feed.subscribe(),
            #[cfg(feature = "postgres")]
            status: match source {
                WindowFeed::Memory(_) => None,
                WindowFeed::Postgres(pg) => {
                    let mut status = pg.status();
                    status.borrow_and_update();
                    Some(status)
                }
            },
        };
        if !signals.live() {
            return None;
        }
        Some(Self {
            id: cmd.id,
            name,
            feed,
            cursor: cmd.cursor,
            set_many: cmd.set_many,
            updates: Box::pin(stream::unfold(signals, Signals::next)),
        })
    }
}

// The caller rotates a ready slot to the back to preserve fairness.
async fn ready(active: &mut [Active<'_>]) -> (usize, Option<Cursor>) {
    poll_fn(|cx| {
        for (i, slot) in active.iter_mut().enumerate() {
            if let Poll::Ready(cursor) = slot.updates.as_mut().poll_next(cx) {
                return Poll::Ready((i, cursor));
            }
        }
        Poll::Pending
    })
    .await
}

async fn reply(socket: &mut WebSocket, id: u32, body: &str) -> bool {
    send(socket, Message::Text(format!("{id}\n{body}").into())).await
}

impl Windows {
    pub fn new() -> Self {
        Self::default()
    }

    /// Register a fixed Feed or PgFeed. Duplicate and empty names are
    /// configuration errors, never a silent replacement of another scope.
    pub fn with(mut self, name: impl Into<String>, feed: impl Into<WindowFeed>) -> Self {
        let name = name.into();
        assert!(
            !name.trim().is_empty() && name.len() <= 128,
            "expected a 1–128 byte window name"
        );
        assert!(
            Arc::make_mut(&mut self.sources)
                .insert(name, feed.into())
                .is_none(),
            "duplicate window"
        );
        self
    }

    /// Mount behind the application's authorization middleware.
    pub fn route<S: Clone + Send + Sync + 'static>(&self) -> MethodRouter<S> {
        let windows = self.clone();
        get(move |upgrade: WebSocketUpgrade| async move {
            websocket_upgrade(upgrade).on_upgrade(move |socket| windows.serve(socket))
        })
    }

    /// For per-account routing, build an authorized registry in the handler.
    pub async fn serve(self, mut socket: WebSocket) {
        let mut active = Vec::<Active>::with_capacity(2);
        let mut last = 0;
        let mut first = match timeout(Duration::from_secs(10), socket.recv()).await {
            Ok(Some(Ok(Message::Text(text)))) => Some(text),
            _ => return,
        };
        let period = Duration::from_secs(25);
        let mut heartbeat = interval_at(Instant::now() + period, period);
        let mut awaiting_pong = false;
        loop {
            let text = if let Some(text) = first.take() {
                text
            } else {
                tokio::select! {
                    (i,update)=ready(&mut active), if !active.is_empty()=>{
                        let mut slot=active.remove(i);
                        if update.is_none(){
                            if !reply(&mut socket,slot.id,"!unavailable").await{return}
                            continue;
                        }
                        if update!=slot.cursor {
                            let (next,frame)=slot.feed.window_frame(slot.cursor,slot.set_many,slot.id);
                            if !send(&mut socket,Message::Text(frame)).await{return}
                            slot.cursor=Some(next);
                        }
                        active.push(slot);
                        continue;
                    }
                    inbound=socket.recv()=>match inbound {
                        Some(Ok(Message::Text(text)))=>text,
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
            let Ok(mut cmd) = serde_json::from_str::<Command>(&text) else {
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
                    last = id;
                    let Some(name) = cmd.window.take() else {
                        return;
                    };
                    let Some(source) = self.sources.get(&name) else {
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
                    if !send(&mut socket, Message::Text(frame)).await {
                        return;
                    }
                    slot.cursor = Some(next);
                    active.push(slot);
                }
            }
        }
    }
}
