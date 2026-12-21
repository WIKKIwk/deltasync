use super::{Cursor, Feed};
use axum::{
    body::Bytes,
    extract::ws::{Message, Utf8Bytes, WebSocket, WebSocketUpgrade},
    routing::{MethodRouter, get},
};
use serde::Deserialize;
use std::{sync::Arc, time::Duration};
use tokio::time::timeout;

/// Apply the built-in route's inbound limits to a custom Axum upgrade.
/// Call before `on_upgrade`. Outgoing snapshots are independent of these limits.
pub fn websocket_upgrade<F>(upgrade: WebSocketUpgrade<F>) -> WebSocketUpgrade<F> {
    // A normal v1 hello or a masked 125-byte control frame fits in 160 bytes. Tungstenite
    // grows on demand up to the existing 4 KiB incoming message limit.
    upgrade
        .read_buffer_size(160)
        .max_frame_size(4096)
        .max_message_size(4096)
}

#[derive(Deserialize)]
struct Hello {
    v: u8,
    cursor: Option<Cursor>,
}

// One entry per feed, cleared on publish or history eviction. Slow sockets
// can hold the old bytes until send completes, never through the idle wait.
pub(super) struct CachedFrame {
    base: Option<Cursor>,
    text: Utf8Bytes,
}

// Expose the exact same allocation used by the public snapshot API.
struct SharedText(Arc<str>);

impl AsRef<[u8]> for SharedText {
    fn as_ref(&self) -> &[u8] {
        self.0.as_bytes()
    }
}

impl Feed {
    fn socket_frame(&self, from: Option<Cursor>) -> (Cursor, Utf8Bytes) {
        let mut state = self.state.lock().unwrap();
        let base = state.replay_base(from);
        if let Some(cached) = &state.socket_frame
            && cached.base == base
        {
            return (state.cursor, cached.text.clone());
        }
        let frame = state.frame(base);
        let bytes = Bytes::from_owner(SharedText(frame.text));
        let text = Utf8Bytes::try_from(bytes).expect("shared str is UTF-8");
        state.socket_frame = Some(CachedFrame {
            base,
            text: text.clone(),
        });
        (frame.cursor, text)
    }

    /// Mount behind the host's authentication and authorization middleware.
    /// Every admitted socket can read this entire view.
    pub fn route<S: Clone + Send + Sync + 'static>(&self) -> MethodRouter<S> {
        let feed = self.clone();
        get(move |upgrade: WebSocketUpgrade| async move {
            websocket_upgrade(upgrade).on_upgrade(move |socket| feed.serve(socket))
        })
    }

    /// For dynamic authorization, select a Feed in the host's upgrade handler.
    pub async fn serve(self, socket: WebSocket) {
        self.serve_socket(socket).await
    }

    pub(crate) async fn serve_socket(&self, mut socket: WebSocket) {
        let Ok(Some(Ok(Message::Text(hello)))) =
            timeout(Duration::from_secs(10), socket.recv()).await
        else {
            return;
        };
        let Ok(Hello { v: 1, mut cursor }) = serde_json::from_str(&hello) else {
            return;
        };
        drop(hello);
        let mut updates = self.subscribe();
        // Schedule the first real ping without waiting on a timer before
        // the initial snapshot or resume acknowledgment.
        let period = Duration::from_secs(25);
        let first_ping = tokio::time::Instant::now() + period;
        let mut heartbeat = None;
        let mut awaiting_pong = false;
        loop {
            let (next, text) = self.socket_frame(cursor);
            cursor = Some(next);
            if !send(&mut socket, Message::Text(text)).await {
                return;
            }
            let heartbeat =
                heartbeat.get_or_insert_with(|| tokio::time::interval_at(first_ping, period));
            loop {
                tokio::select! {
                    event=updates.changed()=>{
                        if event.is_err(){return}
                        if Some(*updates.borrow_and_update())!=cursor{break}
                    },
                    inbound=socket.recv()=>match inbound{
                        Some(Ok(Message::Pong(_)))=>awaiting_pong=false,
                        Some(Ok(Message::Ping(_)))=>{},
                        _=>return
                    },
                    _=heartbeat.tick()=>{
                        if awaiting_pong || !send(&mut socket,Message::Ping(Default::default())).await{return}
                        awaiting_pong=true;
                    }
                }
            }
        }
    }
}

async fn send(socket: &mut WebSocket, msg: Message) -> bool {
    use std::{future::poll_fn, task::Poll};
    use tokio::time::{Instant, timeout_at};

    // Most acknowledgments and deltas flush immediately. Create a timer
    // only for backpressure, keeping the original deadline and write.
    let deadline = Instant::now() + Duration::from_secs(15);
    let mut write = std::pin::pin!(socket.send(msg));
    match poll_fn(|cx| Poll::Ready(write.as_mut().poll(cx))).await {
        Poll::Ready(result) => result.is_ok(),
        Poll::Pending => matches!(Box::pin(timeout_at(deadline, write)).await, Ok(Ok(()))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    fn rows(value: usize) -> Vec<Value> {
        vec![json!({"id":"a","value":value})]
    }

    #[test]
    fn shares_snapshot_and_replay_only_for_the_same_view_and_gap() {
        let feed = Feed::new(rows(0)).unwrap();
        let snapshot = feed.sync(None);
        let (_, initial) = feed.socket_frame(None);
        assert_eq!(initial.as_ptr(), snapshot.text.as_ptr());
        let base = Some(snapshot.cursor);
        let one = feed.publish(rows(1)).unwrap();
        let (_, first) = feed.socket_frame(base);
        let (_, second) = feed.socket_frame(base);
        assert_eq!(first.as_ptr(), second.as_ptr());
        assert_eq!(first.as_str(), feed.sync(base).text.as_ref());
        feed.publish(rows(2)).unwrap();
        let (_, both) = feed.socket_frame(base);
        assert_ne!(both, first);
        assert_eq!(both.as_str(), feed.sync(base).text.as_ref());
        let foreign = Feed::new(rows(42)).unwrap().sync(None).cursor;
        let future = Cursor { rev: 3, ..one };
        for from in [Some(one), Some(foreign), Some(future), None, base] {
            let (cursor, text) = feed.socket_frame(from);
            let expected = feed.sync(from);
            assert_eq!(cursor, expected.cursor);
            assert_eq!(text.as_str(), expected.text.as_ref());
        }
        assert_eq!(initial.as_str(), snapshot.text.as_ref());
    }

    #[test]
    fn cached_replay_cannot_outlive_retention() {
        let feed = Feed::new(rows(0)).unwrap();
        let base = Some(feed.sync(None).cursor);
        feed.publish(rows(1)).unwrap();
        let (_, delta) = feed.socket_frame(base);
        feed.state.lock().unwrap().retention.age = Duration::ZERO;
        let (_, fallback) = feed.socket_frame(base);
        assert_ne!(delta, fallback);
        assert_eq!(fallback.as_str(), feed.sync(None).text.as_ref());
    }
}
