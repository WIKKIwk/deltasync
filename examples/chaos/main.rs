//! Run via run.py. Standard output is reserved for the supervisor.
use axum::Router;
use deltasync::postgres::PgSource;
use futures_util::{SinkExt, StreamExt, stream};
use serde_json::{Value, json};
use sqlx::{PgPool, postgres::PgConnectOptions};
use std::{
    io::{self, Write},
    path::Path,
    time::{Duration, Instant},
};
use tokio::{
    net::{TcpListener, TcpSocket, TcpStream},
    time::timeout,
};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async,
    tungstenite::{Error, Message, error::ProtocolError, protocol::Role},
};

const ROWS: usize = 100_000;
const CLIENTS: usize = 2_000;
// A macOS listener commonly admits 128 pending accepts. Keep headroom for
// probes and application connections without limiting established clients.
const OPEN_LIMIT: usize = 96;
const COLD_LIMIT: usize = 32;
const QUERY: &str = "SELECT id,status FROM orders";
type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

fn request(command: &str) -> String {
    println!("{command}");
    io::stdout().flush().unwrap();
    let mut reply = String::new();
    assert_ne!(io::stdin().read_line(&mut reply).unwrap(), 0);
    reply.trim().to_owned()
}

fn source() -> PgSource {
    PgSource::keyed("chaos_orders", QUERY, "id", None).unwrap()
}

async fn db(dir: &Path) -> PgPool {
    assert!(dir.is_absolute() && dir.join("data/PG_VERSION").is_file());
    let opts = PgConnectOptions::new_without_pgpass()
        .socket(dir)
        .port(5432)
        .username("chaos")
        .database("postgres");
    let pool = PgPool::connect_with(opts).await.unwrap();
    let actual: String = sqlx::query_scalar("SHOW data_directory")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(
        Path::new(&actual).canonicalize().unwrap(),
        dir.join("data").canonicalize().unwrap()
    );
    pool
}

async fn serve(pool: PgPool, port: u16) {
    let feed = source().start(&pool).await.unwrap();
    let app = Router::new().route("/orders", feed.route());
    let listener = TcpListener::bind(("127.0.0.1", port)).await.unwrap();
    println!("{}", listener.local_addr().unwrap().port());
    io::stdout().flush().unwrap();
    axum::serve(listener, app).await.unwrap();
}

async fn open(url: &str, hello: &str) -> Socket {
    let (mut socket, _) = connect_async(url)
        .await
        .expect("WebSocket opening failed before hello");
    socket.send(Message::text(hello.to_owned())).await.unwrap();
    socket
}

// Leave the full snapshot unread with a small TCP receive window. Peek
// establishes that the feed already selected the pre-update snapshot.
async fn stalled(url: &str, port: u16) -> Socket {
    let tcp = TcpSocket::new_v4().unwrap();
    tcp.set_recv_buffer_size(8192).unwrap();
    let tcp = tcp.connect(([127, 0, 0, 1], port).into()).await.unwrap();
    let (mut ws, _) = tokio_tungstenite::client_async(url, MaybeTlsStream::Plain(tcp))
        .await
        .unwrap();
    ws.send(Message::text(r#"{"v":1}"#)).await.unwrap();
    let MaybeTlsStream::Plain(tcp) = ws.get_ref() else {
        unreachable!()
    };
    assert_eq!(tcp.peek(&mut [0]).await.unwrap(), 1);
    ws
}

async fn read(ws: &mut Socket) -> String {
    loop {
        match ws.next().await.unwrap().unwrap() {
            Message::Text(data) => return data.to_string(),
            Message::Ping(_) => ws.flush().await.unwrap(),
            other => panic!("unexpected {other:?}"),
        }
    }
}

async fn verify(pool: &PgPool, rows: &[i32]) {
    let sql = sqlx::query_as::<_, (i32, i32)>("SELECT id,status FROM orders ORDER BY id")
        .fetch_all(pool)
        .await
        .unwrap();
    assert_eq!(sql.len(), ROWS);
    assert_eq!(rows.len(), ROWS);
    for (i, pair) in sql.iter().enumerate() {
        assert_eq!(*pair, ((i + 1) as i32, rows[i]));
    }
}

// All clients begin with the same verified state. Require identical complete
// frames on every socket before applying a transition to that shared state.
struct View {
    cursor: Value,
    rows: Vec<i32>,
}

impl View {
    fn snapshot(text: &str) -> Self {
        let frame: Value = serde_json::from_str(text).unwrap();
        assert_eq!(frame["v"], 1);
        let rows = frame["rows"]
            .as_array()
            .unwrap()
            .iter()
            .enumerate()
            .map(|(i, row)| {
                assert_eq!(row["id"], (i + 1).to_string());
                assert_eq!(row.as_object().unwrap().len(), 2);
                i32::try_from(row["status"].as_i64().unwrap()).unwrap()
            })
            .collect();
        Self {
            cursor: frame["cursor"].clone(),
            rows,
        }
    }

    fn apply(&mut self, text: &str, expected: usize) -> Value {
        let frame: Value = serde_json::from_str(text).unwrap();
        assert_eq!(frame["v"], 1);
        assert_eq!(frame["base"], self.cursor["rev"]);
        assert_eq!(frame["cursor"]["epoch"], self.cursor["epoch"]);
        let changes = frame["changes"].as_array().unwrap();
        assert_eq!(changes.len(), expected);
        assert_eq!(
            frame["cursor"]["rev"],
            self.cursor["rev"].as_u64().unwrap() + expected as u64
        );
        for change in changes {
            assert_eq!(change.as_object().unwrap().len(), 1);
            let fields = change["set"].as_object().unwrap();
            assert!(!fields.is_empty());
            for (id, edit) in fields {
                let key: usize = id.parse().unwrap();
                assert_eq!(edit.as_object().unwrap().len(), 1);
                self.rows[key - 1] = i32::try_from(edit["status"].as_i64().unwrap()).unwrap();
            }
        }
        self.cursor = frame["cursor"].clone();
        frame
    }

    async fn join(&mut self, url: &str, replay: Option<usize>) -> Vec<Socket> {
        let hello = json!({"v":1,"cursor":self.cursor}).to_string();
        let hello = hello.as_str();
        // Queue the whole wave at once. Free each admission slot as soon as
        // the upgrade and hello finish, before waiting for the first reply.
        let width = if replay.is_some() {
            CLIENTS
        } else {
            COLD_LIMIT
        };
        let slots = tokio::sync::Semaphore::new(OPEN_LIMIT);
        let slots = &slots;
        let mut pending = stream::iter(0..CLIENTS)
            .map(|_| async move {
                let permit = slots.acquire().await.unwrap();
                let mut socket = open(url, hello).await;
                drop(permit);
                let frame = read(&mut socket).await;
                if replay.is_none() {
                    // Release the load generator's multi-MiB read buffer.
                    // No writer is active between snapshot and the barrier.
                    // Keep the same upgraded TCP connection for live edits.
                    socket =
                        WebSocketStream::from_raw_socket(socket.into_inner(), Role::Client, None)
                            .await;
                }
                (socket, frame)
            })
            .buffer_unordered(width);
        let mut sockets = Vec::with_capacity(CLIENTS);
        let mut reference = None;
        while let Some((ws, frame)) = pending.next().await {
            if let Some(first) = &reference {
                assert!(first == &frame, "different client response");
            } else {
                if let Some(changes) = replay {
                    self.apply(&frame, changes);
                } else {
                    let next = Self::snapshot(&frame);
                    assert_ne!(next.cursor["epoch"], self.cursor["epoch"]);
                    *self = next;
                }
                reference = Some(frame);
            }
            sockets.push(ws);
            if replay.is_none() && sockets.len().is_multiple_of(500) {
                eprintln!(
                    "fresh snapshots={} server_rss_kib={}",
                    sockets.len(),
                    request("rss")
                );
            }
        }
        assert_eq!(sockets.len(), CLIENTS);
        sockets
    }
}

async fn edit(pool: &PgPool, id: i32) {
    let result = sqlx::query("UPDATE orders SET status=status+1 WHERE id=$1")
        .bind(id)
        .execute(pool)
        .await
        .unwrap();
    assert_eq!(result.rows_affected(), 1);
}

async fn deliver(sockets: &mut [Socket], view: &mut View) -> Value {
    let mut pending = stream::iter(sockets).map(read).buffer_unordered(CLIENTS);
    let first = pending.next().await.unwrap();
    while let Some(frame) = pending.next().await {
        assert_eq!(first, frame);
    }
    view.apply(&first, 1)
}

// A slow reader may get a single replay spanning multiple commits.
async fn catch_up(ws: &mut Socket, history: &[Value]) {
    let mut index = 0;
    while index < history.len() {
        let frame: Value = serde_json::from_str(&read(ws).await).unwrap();
        assert_eq!(frame["v"], 1);
        assert_eq!(frame["base"], history[index]["base"]);
        let changes = frame["changes"].as_array().unwrap();
        assert!(!changes.is_empty());
        for change in changes {
            assert_eq!(change, &history[index]["changes"][0]);
            index += 1;
        }
        assert_eq!(frame["cursor"], history[index - 1]["cursor"]);
    }
}

// Inject an abrupt network loss *only* after the load sockets have passed
// the delivery barrier. A normal client FIN here would leave a second wave
// of ephemeral ports in TIME_WAIT. Never use this for live traffic or for
// cleanup of successful sessions.
fn cut_network(sockets: impl IntoIterator<Item = Socket>) {
    for socket in sockets {
        let MaybeTlsStream::Plain(tcp) = socket.get_ref() else {
            unreachable!("chaos endpoints are loopback ws://")
        };
        tcp.set_zero_linger().unwrap();
        drop(socket);
    }
}

async fn disconnected(sockets: Vec<Socket>) {
    assert_eq!(sockets.len(), CLIENTS);
    stream::iter(sockets)
        .for_each_concurrent(CLIENTS, |mut socket| async move {
            loop {
                match socket.next().await {
                    None
                    | Some(Ok(Message::Close(_)))
                    | Some(Err(
                        Error::Io(_) | Error::Protocol(ProtocolError::ResetWithoutClosingHandshake),
                    )) => break,
                    Some(Ok(Message::Ping(_))) => continue,
                    _ => panic!("expected disconnect without any additional data"),
                }
            }
        })
        .await;
}

// Only HTTP 503 is an acceptable response during database recovery.
async fn available(url: &str) -> bool {
    match connect_async(url).await {
        Ok(_) => true,
        Err(Error::Http(response)) if response.status() == 503 => false,
        _ => panic!("unexpected response during recovery"),
    }
}

// Call only after verify() has compared every row with an ordered SQL read.
fn dart(dir: &Path, stage: &str, view: &View) {
    std::fs::write(
        dir.join("expected.json"),
        serde_json::to_vec(&json!({"cursor":view.cursor,"rows":view.rows})).unwrap(),
    )
    .unwrap();
    assert_eq!(request(stage), "ok");
    eprintln!("Dart {stage} verified={ROWS}");
}

async fn database_crash(
    dir: &Path,
    pool: PgPool,
    url: &str,
    sockets: Vec<Socket>,
    view: &mut View,
) -> (PgPool, Vec<Socket>) {
    // The committed status must survive WAL recovery. The uncommitted
    // value must never appear on any socket or in the replacement SELECT.
    let mut tx = pool.begin().await.unwrap();
    sqlx::query("UPDATE orders SET status=-1 WHERE id=77")
        .execute(&mut *tx)
        .await
        .unwrap();
    request("crash");
    disconnected(sockets).await;
    assert!(!available(url).await, "stale feed allowed a new connection");
    drop(tx);
    drop(pool);
    let start = Instant::now();
    request("resume");
    let pool = db(dir).await;
    while !available(url).await {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let ready = start.elapsed();
    let mut sockets = view.join(url, Some(0)).await;
    let elapsed = start.elapsed();
    verify(&pool, &view.rows).await;
    assert_eq!(view.rows[76], 1);
    edit(&pool, 78).await;
    deliver(&mut sockets, view).await;
    verify(&pool, &view.rows).await;
    eprintln!(
        "postgres immediate stop disconnected={CLIENTS} offline=503 ready_ms={} recovered={CLIENTS} total_ms={} rollback=ok",
        ready.as_millis(),
        elapsed.as_millis()
    );
    (pool, sockets)
}

async fn restart(dir: &Path, pool: &PgPool, url: &str, sockets: Vec<Socket>, view: &mut View) {
    request("kill");
    disconnected(sockets).await;
    edit(pool, 99999).await;
    let start = Instant::now();
    let port = request("start");
    assert_eq!(url, format!("ws://127.0.0.1:{port}/orders"));
    let ready = start.elapsed();
    eprintln!("waiting for fresh snapshots");
    let mut sockets = view.join(url, None).await;
    let elapsed = start.elapsed();
    verify(pool, &view.rows).await;
    assert_eq!(view.rows[99998], 1);
    let live = Instant::now();
    edit(pool, 99).await;
    deliver(&mut sockets, view).await;
    eprintln!("post-restart live_us={}", live.elapsed().as_micros());
    verify(pool, &view.rows).await;
    eprintln!("post-update server_rss_kib={}", request("rss"));
    dart(dir, "server", view);
    // Finish on the listener side. Otherwise dropping 2,000 live clients
    // here ties up 2,000 more ephemeral source ports in TIME_WAIT per run.
    request("kill");
    disconnected(sockets).await;
    eprintln!(
        "server restart ready_ms={} fresh_snapshots={CLIENTS} total_ms={} live=ok",
        ready.as_millis(),
        elapsed.as_millis()
    );
}

async fn run(dir: &Path, pool: PgPool) {
    sqlx::raw_sql(&format!(
        "CREATE TABLE orders(id int PRIMARY KEY, status int NOT NULL);
        INSERT INTO orders SELECT n,0 FROM generate_series(1,{ROWS}) n;"
    ))
    .execute(&pool)
    .await
    .unwrap();
    source()
        .install_trigger(&pool, "public", "orders")
        .await
        .unwrap();
    let port = request("start").parse::<u16>().unwrap();
    let url = format!("ws://127.0.0.1:{port}/orders");
    eprintln!("wave={CLIENTS} open_limit={OPEN_LIMIT} cold_limit={COLD_LIMIT}");
    let mut cold = open(&url, r#"{"v":1}"#).await;
    let baseline = read(&mut cold).await;
    let mut view = View::snapshot(&baseline);
    drop(cold);
    verify(&pool, &view.rows).await;
    let start = Instant::now();
    let mut sockets = view.join(&url, Some(0)).await;
    eprintln!(
        "baseline rows={ROWS} clients={CLIENTS} join_ms={}",
        start.elapsed().as_millis()
    );

    eprintln!("warm server_rss_kib={}", request("rss"));
    let mut blocked = stalled(&url, port).await;
    // Leave 100 sockets unread while the other 1,900 consume live changes.
    let mut slow = sockets.split_off(CLIENTS - 100);
    let mut history = Vec::new();
    for id in [1, 50000, 100000] {
        edit(&pool, id).await;
        history.push(deliver(&mut sockets, &mut view).await);
    }
    for ws in &mut slow {
        catch_up(ws, &history).await;
    }
    assert!(
        read(&mut blocked).await == baseline,
        "stalled snapshot changed"
    );
    catch_up(&mut blocked, &history).await;
    drop(blocked);
    eprintln!("stalled snapshot bytes={} replay=ok", baseline.len());
    drop(baseline);
    verify(&pool, &view.rows).await;
    eprintln!("paused readers 100/100 caught up, active 1900/1900 verified");

    let mut probe = open(&url, &json!({"v":1,"cursor":view.cursor}).to_string()).await;
    view.apply(&read(&mut probe).await, 0);
    cut_network(slow.into_iter().chain(sockets));
    edit(&pool, 42).await;
    // Wait for the commit to be published before timing the reconnect burst.
    let barrier = read(&mut probe).await;
    drop(probe);
    let start = Instant::now();
    let mut sockets = view.join(&url, Some(1)).await;
    let elapsed = start.elapsed();
    assert_eq!(
        view.cursor,
        serde_json::from_str::<Value>(&barrier).unwrap()["cursor"]
    );
    verify(&pool, &view.rows).await;
    eprintln!(
        "network loss recovered={CLIENTS} replay_ms={}",
        elapsed.as_millis()
    );
    edit(&pool, 77).await;
    deliver(&mut sockets, &mut view).await;
    verify(&pool, &view.rows).await;
    dart(dir, "cache", &view);
    let (pool, sockets) = database_crash(dir, pool, &url, sockets, &mut view).await;
    dart(dir, "database", &view);
    restart(dir, &pool, &url, sockets, &mut view).await;
}

#[tokio::main]
async fn main() {
    let args: Vec<_> = std::env::args().collect();
    let dir = Path::new(&args[2]);
    let pool = db(dir).await;
    match args[1].as_str() {
        "serve" => serve(pool, args[3].parse().unwrap()).await,
        "clients" => timeout(Duration::from_secs(100), run(dir, pool))
            .await
            .expect("chaos timeout"),
        _ => panic!("use run.py"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[should_panic(expected = "assertion")]
    fn reject_a_gap_even_when_the_final_status_looks_correct() {
        let mut view = View {
            cursor: json!({"epoch":[0,0,0,1],"rev":2}),
            rows: vec![0],
        };
        view.apply(r#"{"v":1,"base":3,"cursor":{"epoch":[0,0,0,1],"rev":4},"changes":[{"set":{"1":{"status":1}}}]}"#,1);
    }
}
