//! On demand, after all warm recipients cross the delivery barrier, time a
//! full snapshot in the server and verify every row on a separate connection.
use super::{ADDR, Edit, Message, ROWS, Value, WIDTH};
use axum::{Router, extract::ws, routing::get};
use deltasync::postgres::{PgFeed, PgSource};
use futures_util::{SinkExt, StreamExt};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};

// One benchmark feed per process. Keep the counter off the matched
// before/after path and opt into a separate projection verification.
static PROJECTED: AtomicUsize = AtomicUsize::new(0);

pub fn verify_projection() -> bool {
    std::env::var("BENCH_SNAPSHOT").as_deref() == Ok("project")
}

pub fn project(source: PgSource) -> PgSource {
    source.project(|row| {
        PROJECTED.fetch_add(1, Ordering::Relaxed);
        let mut out = row.clone();
        out["active"] = Value::Bool(row["status"].as_i64().unwrap() > 0);
        out
    })
}

pub fn enabled() -> bool {
    std::env::var_os("BENCH_SNAPSHOT").is_some()
}

pub fn mount(app: Router, feed: PgFeed) -> Router {
    app.route(
        "/snapshot",
        get(move |upgrade: ws::WebSocketUpgrade| async move {
            upgrade.on_upgrade(move |mut socket| async move {
                while let Some(Ok(ws::Message::Text(request))) = socket.recv().await {
                    if verify_projection() {
                        let calls = PROJECTED.load(Ordering::Relaxed);
                        assert_eq!(request.as_str(), calls.to_string());
                        println!("PROJECTED {calls}");
                    }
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
    expected_calls: usize,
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
            expected_calls: ROWS,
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
        self.expected_calls += if matches!(edit, Edit::Mixed) {
            WIDTH
        } else {
            1
        };
        self.socket
            .send(Message::text(self.expected_calls.to_string()))
            .await
            .unwrap();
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
        let derived = verify_projection();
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
            if derived {
                assert_eq!(row["active"], self.status[id] > 0);
            }
        }
        Duration::from_nanos(nanos)
    }
}
