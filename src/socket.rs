use super::{
    Cursor, DeltaUpgrade, Feed,
    transport::{INPUT_LIMIT, READ_BUFFER, Transport},
};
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
        .read_buffer_size(READ_BUFFER)
        .max_frame_size(INPUT_LIMIT)
        .max_message_size(INPUT_LIMIT)
}

#[derive(Deserialize)]
struct Hello {
    v: u8,
    cursor: Option<Cursor>,
    #[serde(default)]
    set_many: bool,
}

// Keep v1 history and its retention accounting unchanged. Only the
// most recent single-step patch may have an alternative encoding.
pub(super) fn shared_patch(
    cursor: Cursor,
    change: &serde_json::Value,
    encoded_len: usize,
) -> Option<Utf8Bytes> {
    if encoded_len > 256 * 1024 {
        return None;
    }
    let sets = change.get("set")?.as_object()?;
    if change.as_object()?.len() != 1 || !(4..=4096).contains(&sets.len()) {
        return None;
    }
    let fields = sets.values().next()?;
    // Restrict grouping to scalar fields with exact equality. For example,
    // -0.0 and 0.0 compare equal but have different JSON representations.
    if fields
        .as_object()?
        .values()
        .any(|v| v.is_f64() || v.is_array() || v.is_object())
        || !sets.values().all(|v| v == fields)
    {
        return None;
    }
    let ids = sets.keys().collect::<Vec<_>>();
    let compact = serde_json::json!({"set_many":{"ids":ids,"fields":fields}});
    let body = serde_json::to_string(&compact).unwrap();
    if body.len() >= encoded_len {
        return None;
    }
    Some(
        format!(
            r#"{{"v":1,"base":{},"cursor":{},"changes":[{}]}}"#,
            cursor.rev - 1,
            serde_json::to_string(&cursor).unwrap(),
            body
        )
        .into(),
    )
}

// One entry per feed, cleared on publish or history eviction. Slow sockets
// can hold the old bytes until send completes, never through the idle wait.
pub(super) struct CachedFrame {
    base: Option<Cursor>,
    text: Utf8Bytes,
    // One common subscription ID only, never a map of client-provided IDs.
    tagged: Option<(u32, Utf8Bytes)>,
}

fn tag(id: u32, body: &str) -> Utf8Bytes {
    use std::fmt::Write;
    let mut out = String::with_capacity(body.len() + 11);
    writeln!(out, "{id}").unwrap();
    out.push_str(body);
    out.into()
}

// Expose the exact same allocation used by the public snapshot API.
struct SharedText(Arc<str>);

impl AsRef<[u8]> for SharedText {
    fn as_ref(&self) -> &[u8] {
        self.0.as_bytes()
    }
}

impl Feed {
    fn socket_frame(&self, from: Option<Cursor>, set_many: bool) -> (Cursor, Utf8Bytes) {
        self.frame_for(from, set_many, None)
    }

    pub(crate) fn window_frame(
        &self,
        from: Option<Cursor>,
        set_many: bool,
        id: u32,
    ) -> (Cursor, Utf8Bytes) {
        self.frame_for(from, set_many, Some(id))
    }

    fn frame_for(
        &self,
        from: Option<Cursor>,
        set_many: bool,
        window: Option<u32>,
    ) -> (Cursor, Utf8Bytes) {
        let mut state = self.state.lock().unwrap();
        let base = state.replay_base(from);
        let cursor = state.cursor;
        let text = if set_many
            && base.is_some_and(|c| cursor.rev - c.rev == 1)
            && let Some(frame) = &state.many_frame
        {
            frame.clone()
        } else {
            if state.socket_frame.as_ref().is_none_or(|f| f.base != base) {
                let frame = state.frame(base);
                let bytes = Bytes::from_owner(SharedText(frame.text));
                let text = Utf8Bytes::try_from(bytes).expect("shared str is UTF-8");
                state.socket_frame = Some(CachedFrame {
                    base,
                    text,
                    tagged: None,
                });
            }
            let cached = state.socket_frame.as_mut().unwrap();
            if let Some(id) = window
                && base.is_some()
                && cached.text.len() <= 4096
            {
                let (key, tagged) = cached
                    .tagged
                    .get_or_insert_with(|| (id, tag(id, &cached.text)));
                if *key == id {
                    return (cursor, tagged.clone());
                }
            }
            cached.text.clone()
        };
        // Copy large snapshots, alternate IDs and negotiated patches outside the lock.
        drop(state);
        (
            cursor,
            match window {
                Some(id) => tag(id, &text),
                None => text,
            },
        )
    }

    /// Mount behind the host's authentication and authorization middleware.
    /// Every admitted socket can read this entire view.
    pub fn route<S: Clone + Send + Sync + 'static>(&self) -> MethodRouter<S> {
        let feed = self.clone();
        get(move |upgrade: DeltaUpgrade| async move { feed.upgrade(upgrade) })
    }

    /// Upgrade after the host has authorized this feed.
    pub fn upgrade(self, upgrade: DeltaUpgrade) -> axum::response::Response {
        upgrade.start(None, move |socket| async move {
            self.serve_socket(socket).await
        })
    }

    /// For dynamic authorization, select a Feed in the host's upgrade handler.
    pub async fn serve(self, socket: WebSocket) {
        self.serve_socket(Transport::Axum(socket)).await
    }

    pub(crate) async fn serve_socket(&self, mut socket: Transport) {
        let Ok(Some(Ok(Message::Text(hello)))) =
            timeout(Duration::from_secs(10), socket.recv()).await
        else {
            return;
        };
        let Ok(Hello {
            v: 1,
            mut cursor,
            set_many,
        }) = serde_json::from_str(&hello)
        else {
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
            let (next, text) = self.socket_frame(cursor, set_many);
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

pub(crate) async fn send(socket: &mut Transport, msg: Message) -> bool {
    use std::{future::poll_fn, task::Poll};
    use tokio::time::{Instant, timeout_at};

    // Most acknowledgments and deltas flush immediately. Create a timer
    // only for backpressure, keeping the original deadline and write.
    let deadline = Instant::now() + Duration::from_secs(15);
    let mut write = std::pin::pin!(socket.write(msg, false));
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
        let (_, initial) = feed.socket_frame(None, false);
        assert_eq!(initial.as_ptr(), snapshot.text.as_ptr());
        let base = Some(snapshot.cursor);
        let one = feed.publish(rows(1)).unwrap();
        let (_, first) = feed.socket_frame(base, false);
        let (_, second) = feed.socket_frame(base, false);
        assert_eq!(first.as_ptr(), second.as_ptr());
        assert_eq!(first.as_str(), feed.sync(base).text.as_ref());
        feed.publish(rows(2)).unwrap();
        let (_, both) = feed.socket_frame(base, false);
        assert_ne!(both, first);
        assert_eq!(both.as_str(), feed.sync(base).text.as_ref());
        let foreign = Feed::new(rows(42)).unwrap().sync(None).cursor;
        let future = Cursor { rev: 3, ..one };
        for from in [Some(one), Some(foreign), Some(future), None, base] {
            let (cursor, text) = feed.socket_frame(from, false);
            let expected = feed.sync(from);
            assert_eq!(cursor, expected.cursor);
            assert_eq!(text.as_str(), expected.text.as_ref());
        }
        assert_eq!(initial.as_str(), snapshot.text.as_ref());
    }

    #[test]
    fn tagged_frames_are_scoped_to_the_id_gap_and_publication() {
        let feed = Feed::new(rows(0)).unwrap();
        let base = Some(feed.sync(None).cursor);
        let one = Some(feed.publish(rows(1)).unwrap());
        let (_, first) = feed.window_frame(base, false, 7);
        assert_eq!(first.as_ptr(), feed.window_frame(base, true, 7).1.as_ptr());
        assert_eq!(first.as_str(), format!("7\n{}", feed.sync(base).text));
        for id in [u32::MAX, 7] {
            let raw = feed.sync(base).text;
            assert_eq!(
                feed.window_frame(base, false, id).1.as_str(),
                format!("{id}\n{raw}")
            );
            assert_eq!(feed.socket_frame(base, false).1.as_str(), raw.as_ref());
        }
        feed.publish(rows(2)).unwrap();
        for from in [base, one, None] {
            let expected = feed.sync(from);
            let (cursor, text) = feed.window_frame(from, true, 7);
            assert_eq!(expected.cursor, cursor);
            assert_eq!(text.as_str(), format!("7\n{}", expected.text));
        }
        assert!(
            feed.state
                .lock()
                .unwrap()
                .socket_frame
                .as_ref()
                .unwrap()
                .tagged
                .is_none()
        );
        feed.publish(vec![json!({"id":"a","value":"x".repeat(5000)})])
            .unwrap();
        feed.window_frame(one, false, 7);
        assert!(
            feed.state
                .lock()
                .unwrap()
                .socket_frame
                .as_ref()
                .unwrap()
                .tagged
                .is_none()
        );
    }

    #[test]
    fn grouped_frames_respect_negotiation_history_and_retention() {
        let rows = |status| {
            ["1", "01", "a\"", "ü"]
                .map(|id| json!({"id":id,"state":status}))
                .to_vec()
        };
        let feed = Feed::new(rows(0)).unwrap();
        let base = Some(feed.sync(None).cursor);
        let first = Some(feed.publish(rows(1)).unwrap());
        let (_, compact) = feed.socket_frame(base, true);
        let raw = feed.window_frame(base, false, 1).1;
        assert_eq!(
            feed.window_frame(base, true, 1).1.as_str(),
            format!("1\n{compact}")
        );
        assert_eq!(feed.window_frame(base, false, 1).1, raw);
        let frame: Value = serde_json::from_str(&compact).unwrap();
        assert_eq!(
            frame["changes"][0],
            json!({"set_many":{"ids":["01","1","a\"","ü"],"fields":{"state":1}}})
        );
        assert_eq!(compact.as_ptr(), feed.socket_frame(base, true).1.as_ptr());
        assert_eq!(
            feed.socket_frame(base, false).1.as_str(),
            feed.sync(base).text.as_ref()
        );
        feed.publish(rows(2)).unwrap();
        let foreign = Feed::new(rows(0)).unwrap().publish(rows(1)).unwrap();
        for from in [None, base, Some(foreign)] {
            assert_eq!(
                feed.socket_frame(from, true).1.as_str(),
                feed.sync(from).text.as_ref()
            );
        }
        assert!(
            feed.socket_frame(first, true)
                .1
                .as_str()
                .contains("set_many")
        );
        feed.state.lock().unwrap().retention.age = Duration::ZERO;
        assert_eq!(
            feed.socket_frame(first, true).1.as_str(),
            feed.sync(None).text.as_ref()
        );
        assert!(feed.state.lock().unwrap().many_frame.is_none());
    }

    #[test]
    fn ineligible_batches_stay_on_the_original_wire_path() {
        let cursor = Cursor {
            epoch: [0; 4],
            rev: 1,
        };
        let patch =
            json!({"set":{"a":{"state":1},"b":{"state":1},"c":{"state":1},"d":{"state":1}}});
        for (key, value) in [
            ("remove", json!(["old"])),
            ("edit", json!({"ops":[]})),
            ("unset", json!({"a":["v"]})),
        ] {
            let mut change = patch.clone();
            change[key] = value;
            assert!(shared_patch(cursor, &change, 200).is_none());
        }
        let mut different = patch;
        different["set"]["d"]["state"] = json!(2);
        assert!(shared_patch(cursor, &different, 200).is_none());
        for v in [json!(-0.0), json!({"nested":1}), json!([1])] {
            for fields in different["set"].as_object_mut().unwrap().values_mut() {
                fields["state"] = v.clone();
            }
            assert!(shared_patch(cursor, &different, 200).is_none());
        }
    }

    #[test]
    fn cached_replay_cannot_outlive_retention() {
        let feed = Feed::new(rows(0)).unwrap();
        let base = Some(feed.sync(None).cursor);
        feed.publish(rows(1)).unwrap();
        let (_, delta) = feed.socket_frame(base, false);
        feed.state.lock().unwrap().retention.age = Duration::ZERO;
        let (_, fallback) = feed.socket_frame(base, false);
        assert_ne!(delta, fallback);
        assert_eq!(fallback.as_str(), feed.sync(None).text.as_ref());
    }
}
