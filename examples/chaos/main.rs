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
    net::{TcpListener, TcpStream},
    time::timeout,
};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async, tungstenite::Message};

const ROWS: usize = 100_000;
const CLIENTS: usize = 2_000;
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
    let (mut socket, _) = connect_async(url).await.unwrap();
    socket.send(Message::text(hello.to_owned())).await.unwrap();
    socket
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

    async fn join(&mut self, url: &str, changes: usize) -> Vec<Socket> {
        let hello = json!({"v":1,"cursor":self.cursor}).to_string();
        let hello = hello.as_str();
        let mut pending = stream::iter(0..CLIENTS)
            .map(|_| async move {
                let mut socket = open(url, hello).await;
                let frame = read(&mut socket).await;
                (socket, frame)
            })
            .buffer_unordered(CLIENTS);
        let mut sockets = Vec::with_capacity(CLIENTS);
        let mut reference = None;
        while let Some((ws, frame)) = pending.next().await {
            if let Some(first) = &reference {
                assert!(first == &frame, "different client response");
            } else {
                self.apply(&frame, changes);
                reference = Some(frame);
            }
            sockets.push(ws);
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

async fn run(pool: PgPool) {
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
    let url = format!("ws://127.0.0.1:{}/orders", request("start"));
    let mut cold = open(&url, r#"{"v":1}"#).await;
    let mut view = View::snapshot(&read(&mut cold).await);
    drop(cold);
    verify(&pool, &view.rows).await;
    let start = Instant::now();
    let mut sockets = view.join(&url, 0).await;
    eprintln!(
        "baseline rows={ROWS} clients={CLIENTS} join_ms={}",
        start.elapsed().as_millis()
    );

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
    verify(&pool, &view.rows).await;
    eprintln!("paused readers 100/100 caught up, active 1900/1900 verified");

    let mut probe = open(&url, &json!({"v":1,"cursor":view.cursor}).to_string()).await;
    view.apply(&read(&mut probe).await, 0);
    drop(slow);
    drop(sockets);
    edit(&pool, 42).await;
    // Wait for the commit to be published before timing the reconnect burst.
    let barrier = read(&mut probe).await;
    drop(probe);
    let start = Instant::now();
    let mut sockets = view.join(&url, 1).await;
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
}

#[tokio::main]
async fn main() {
    let args: Vec<_> = std::env::args().collect();
    let pool = db(Path::new(&args[2])).await;
    match args[1].as_str() {
        "serve" => serve(pool, args[3].parse().unwrap()).await,
        "clients" => timeout(Duration::from_secs(100), run(pool))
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
