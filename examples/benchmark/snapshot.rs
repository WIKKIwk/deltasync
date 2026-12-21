//! On demand, after all warm recipients cross the delivery barrier, time a
//! full snapshot in the server and verify every row on a separate connection.
use super::{ADDR, Edit, Message, ROWS, Value, WIDTH};
use axum::{Router, extract::ws, routing::get};
use deltasync::postgres::PgFeed;
use futures_util::{SinkExt, StreamExt};
use std::time::{Duration, Instant};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};

pub fn enabled() -> bool {
    std::env::var_os("BENCH_SNAPSHOT").is_some()
}

pub fn mount(app: Router, feed: PgFeed) -> Router {
    app.route(
        "/snapshot",
        get(move |upgrade: ws::WebSocketUpgrade| async move {
            upgrade.on_upgrade(move |mut socket| async move {
                while let Some(Ok(ws::Message::Text(_))) = socket.recv().await {
                    let start = Instant::now();
                    let frame = feed.sync(None);
                    let nanos = start.elapsed().as_nanos();
                    assert!(std::sync::Arc::ptr_eq(&frame.text, &feed.sync(None).text));
                    socket
                        .send(ws::Message::Text(nanos.to_string().into()))
                        .await
                        .unwrap();
                    socket
                        .send(ws::Message::Text(frame.text.as_ref().into()))
                        .await
                        .unwrap();
                }
            })
        }),
    )
}

pub struct Probe {
    socket: WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>,
    status: Vec<i32>,
    moves: usize,
    epoch: Value,
}

impl Probe {
    pub async fn connect(cursor: &Value) -> Self {
        let (socket, _) = connect_async(format!("ws://{ADDR}/snapshot"))
            .await
            .unwrap();
        Self {
            socket,
            status: vec![0; ROWS + 1],
            moves: 0,
            epoch: cursor["epoch"].clone(),
        }
    }

    pub async fn check(&mut self, edit: Edit, step: usize, revision: usize) -> Duration {
        let (id, value) = edit.params(step);
        match edit {
            Edit::Status => self.status[id as usize] = value,
            Edit::Move => self.moves = step,
            Edit::Mixed => self.status[1..=WIDTH].fill(value),
            Edit::History(_) => unreachable!(),
        }
        self.socket.send(Message::text("snapshot")).await.unwrap();
        let nanos = self
            .socket
            .next()
            .await
            .unwrap()
            .unwrap()
            .into_text()
            .unwrap()
            .parse()
            .unwrap();
        let text = self
            .socket
            .next()
            .await
            .unwrap()
            .unwrap()
            .into_text()
            .unwrap();
        let frame: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(frame["v"], 1);
        assert_eq!(frame["cursor"]["epoch"], self.epoch);
        assert_eq!(frame["cursor"]["rev"], revision);
        let rows = frame["rows"].as_array().unwrap();
        assert_eq!(rows.len(), ROWS);
        for (i, row) in rows.iter().enumerate() {
            let id = (i + ROWS - self.moves) % ROWS + 1;
            let rank = if i < self.moves {
                i as i32 - self.moves as i32
            } else {
                id as i32
            };
            assert_eq!(row["id"], id.to_string());
            assert_eq!(row["priority"], rank);
            assert_eq!(row["status"], self.status[id]);
        }
        Duration::from_nanos(nanos)
    }
}
