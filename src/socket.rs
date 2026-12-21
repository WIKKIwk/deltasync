use super::{Cursor, Feed};
use axum::{
    extract::ws::{Message, WebSocket, WebSocketUpgrade},
    routing::{MethodRouter, get},
};
use serde::Deserialize;
use std::time::Duration;
use tokio::time::timeout;

/// Apply the built-in route's inbound limits to a custom Axum upgrade.
/// Call before `on_upgrade`. Outgoing snapshots are independent of these limits.
pub fn websocket_upgrade<F>(upgrade: WebSocketUpgrade<F>) -> WebSocketUpgrade<F> {
    // A v1 hello and control frames normally fit in 512 bytes. Tungstenite
    // grows on demand up to the existing 4 KiB incoming message limit.
    upgrade
        .read_buffer_size(512)
        .max_frame_size(4096)
        .max_message_size(4096)
}

#[derive(Deserialize)]
struct Hello {
    v: u8,
    cursor: Option<Cursor>,
}

impl Feed {
    /// Mount behind the host's authentication and authorization middleware.
    /// Every admitted socket can read this entire view.
    pub fn route<S: Clone + Send + Sync + 'static>(&self) -> MethodRouter<S> {
        let feed = self.clone();
        get(move |upgrade: WebSocketUpgrade| async move {
            websocket_upgrade(upgrade).on_upgrade(move |socket| feed.serve(socket))
        })
    }

    /// For dynamic authorization, select a Feed in the host's upgrade handler.
    pub async fn serve(self, mut socket: WebSocket) {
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
        let mut heartbeat = tokio::time::interval(Duration::from_secs(25));
        heartbeat.tick().await;
        let mut awaiting_pong = false;
        loop {
            let frame = self.sync(cursor);
            cursor = Some(frame.cursor);
            if !send(&mut socket, Message::Text(frame.text.as_ref().into())).await {
                return;
            }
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
    matches!(
        timeout(Duration::from_secs(15), socket.send(msg)).await,
        Ok(Ok(()))
    )
}
