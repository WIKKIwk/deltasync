//! Short, closed-loop Linux benchmark. Run via the disposable benchmark workflow.
mod metrics;
use axum::Router;
use deltasync::postgres::PgSource;
use futures_util::{SinkExt, StreamExt, stream};
use metrics::{Resources, latency};
use serde_json::{Value, json};
use sqlx::PgPool;
use std::time::{Duration, Instant};
use tokio::{net::TcpListener, sync::mpsc, time::timeout};
use tokio_tungstenite::{connect_async, tungstenite::Message};

const ROWS: usize = 100_000;
const CLIENTS: usize = 2_000;
const ADDR: &str = "127.0.0.1:18099";
const SELECT: &str = "SELECT id, priority, status FROM public.bench_orders";

async fn pool() -> PgPool {
    let url = std::env::var("DELTASYNC_BENCH_URL").unwrap();
    let pool = PgPool::connect(&url).await.unwrap();
    let db: String = sqlx::query_scalar("SELECT current_database()")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(db, "deltasync_bench");
    pool
}

async fn serve() {
    let pool = pool().await;
    // Fail on any existing table. Never clear an existing database.
    sqlx::raw_sql(&format!("CREATE TABLE public.bench_orders(id bigint PRIMARY KEY, priority integer NOT NULL, status integer NOT NULL);
        INSERT INTO public.bench_orders SELECT n,n,0 FROM generate_series(1,{ROWS}) n;
        CREATE INDEX ON public.bench_orders(priority,id); ANALYZE public.bench_orders;"))
        .execute(&pool).await.unwrap();
    let source = PgSource::keyed("bench_changes", SELECT, "priority", None).unwrap();
    source
        .install_trigger(&pool, "public", "bench_orders")
        .await
        .unwrap();
    let start = Instant::now();
    let feed = source.start(&pool).await.unwrap();
    let app = Router::new().route("/orders", feed.route());
    let listener = TcpListener::bind(ADDR).await.unwrap();
    println!(
        "BENCH_READY load_ms={}",
        start.elapsed().as_secs_f64() * 1000.
    );
    axum::serve(listener, app).await.unwrap();
}

#[derive(Clone, Copy)]
enum Edit {
    Status,
    Move,
}
impl Edit {
    fn params(self, step: usize) -> (i64, i32) {
        match self {
            Self::Status => ((step * 7919 % ROWS + 1) as i64, step as i32),
            Self::Move => ((ROWS + 1 - step) as i64, -(step as i32)),
        }
    }

    fn field(self) -> &'static str {
        match self {
            Self::Status => "status",
            Self::Move => "priority",
        }
    }

    fn verify(self, frame: &Value, rev: usize, step: usize) {
        assert_eq!(frame["base"], rev - 1);
        assert_eq!(frame["cursor"]["rev"], rev);
        assert_eq!(frame["changes"].as_array().unwrap().len(), 1);
        let change = &frame["changes"][0];
        let (id, value) = self.params(step);
        assert_eq!(change["set"][id.to_string()][self.field()], value);
        if matches!(self, Self::Move) {
            assert_eq!(
                change["edit"]["ops"],
                json!([[0, ROWS - 1, 1], [0, 0, ROWS - 1]])
            );
        }
    }
}

struct Delivery {
    client: usize,
    at: Instant,
    bytes: usize,
    frame: Value,
}

struct Driver {
    db: PgPool,
    resources: Resources,
    rx: mpsc::Receiver<Delivery>,
    revision: usize,
}

impl Driver {
    async fn measure(&mut self, edit: Edit, rounds: usize, offset: usize) -> Value {
        let sql = format!(
            "UPDATE public.bench_orders SET {}=$1 WHERE id=$2",
            edit.field()
        );
        let mut samples = Vec::with_capacity(rounds * CLIENTS);
        let mut last = Vec::new();
        let mut bytes = 0usize;
        let mut seen = vec![0; CLIENTS];
        metrics::reset(&self.db).await;
        let before = self.resources.sample();
        for round in 1..=rounds {
            let step = round + offset;
            let (id, value) = edit.params(step);
            self.revision += 1;
            let start = Instant::now();
            let result = sqlx::query(&sql)
                .bind(value)
                .bind(id)
                .execute(&self.db)
                .await
                .unwrap();
            assert_eq!(result.rows_affected(), 1);
            let mut worst = Duration::ZERO;
            for _ in 0..CLIENTS {
                let msg = self.rx.recv().await.unwrap();
                assert_ne!(seen[msg.client], round, "duplicate delivery");
                seen[msg.client] = round;
                edit.verify(&msg.frame, self.revision, step);
                let elapsed = msg.at.duration_since(start);
                samples.push(elapsed);
                worst = worst.max(elapsed);
                bytes += msg.bytes;
            }
            last.push(worst);
        }
        let after = self.resources.sample();
        let usage = before.report(&after);
        json!({"updates":rounds,"deliveries":samples.len(),"json_bytes":bytes,
            "delivery_ms":latency(&mut samples),"last_client_ms":latency(&mut last),
            "usage":usage,"sql":metrics::statements(&self.db,rounds).await})
    }
}

async fn run() {
    let db = pool().await;
    let resources = Resources::new();
    let url = format!("ws://{ADDR}/orders");
    // Read and verify a real cold snapshot before sharing its resume cursor.
    let start = Instant::now();
    let (mut cold, _) = connect_async(url.as_str()).await.unwrap();
    cold.send(Message::text(r#"{"v":1}"#)).await.unwrap();
    let first = cold.next().await.unwrap().unwrap().into_text().unwrap();
    let cold_ms = start.elapsed().as_secs_f64() * 1000.;
    let size = first.len();
    let cursor = {
        let frame: Value = serde_json::from_str(&first).unwrap();
        let rows = frame["rows"].as_array().unwrap();
        assert_eq!(rows.len(), ROWS);
        for (i, row) in rows.iter().enumerate() {
            assert_eq!(row["id"], (i + 1).to_string());
            assert_eq!(row["priority"], i + 1);
            assert_eq!(row["status"], 0);
        }
        frame["cursor"].clone()
    };
    drop(first);
    cold.close(None).await.unwrap();
    drop(cold);
    let hello = json!({"v":1,"cursor":cursor}).to_string();
    let (tx, rx) = mpsc::channel(CLIENTS * 2);
    let before = resources.sample();
    let ack_bytes = stream::iter(0..CLIENTS)
        .map(|client| {
            let (url, hello, tx, cursor) = (&url, &hello, tx.clone(), &cursor);
            async move {
                let (mut ws, _) = connect_async(url.as_str()).await.unwrap();
                ws.send(Message::text(hello.clone())).await.unwrap();
                let ack = ws.next().await.unwrap().unwrap().into_text().unwrap();
                let frame: Value = serde_json::from_str(&ack).unwrap();
                assert_eq!(frame["changes"], json!([]));
                assert_eq!(frame["cursor"], *cursor);
                tokio::spawn(async move {
                    while let Some(item) = ws.next().await {
                        match item.unwrap() {
                            Message::Text(data) => {
                                let at = Instant::now();
                                let frame = serde_json::from_str(&data).unwrap();
                                if tx
                                    .send(Delivery {
                                        client,
                                        at,
                                        bytes: data.len(),
                                        frame,
                                    })
                                    .await
                                    .is_err()
                                {
                                    break;
                                }
                            }
                            Message::Ping(_) => ws.flush().await.unwrap(),
                            _ => panic!("unexpected socket event"),
                        }
                    }
                });
                ack.len()
            }
        })
        .buffer_unordered(48)
        .fold(0usize, |n, b| async move { n + b })
        .await;
    drop(tx);
    let joined = before.report(&resources.sample());
    let mut driver = Driver {
        db,
        resources,
        rx,
        revision: 0,
    };
    let _ = driver.measure(Edit::Status, 5, 0).await;
    let status = driver.measure(Edit::Status, 60, 5).await;
    let reorder = driver.measure(Edit::Move, 10, 0).await;
    let result = json!({"rows":ROWS,"clients":CLIENTS,"cold_ms":cold_ms,"cold_json_bytes":size,
        "join":joined,"hello_bytes":hello.len()*CLIENTS,"ack_bytes":ack_bytes,
        "status":status,"reorder":reorder});
    println!("BENCH_RESULT {result}");
}

#[tokio::main(worker_threads = 2)]
async fn main() {
    match std::env::args().nth(1).as_deref() {
        Some("serve") => serve().await,
        Some("clients") => timeout(Duration::from_secs(60), run())
            .await
            .expect("load test exceeded 60s"),
        _ => panic!("expected serve or clients"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    #[should_panic]
    fn rejects_stale_revisions() {
        Edit::Status.verify(
            &json!({"base":0,"cursor":{"rev":1},"changes":[{"set":{"7920":{"status":1}}}]}),
            2,
            1,
        );
    }

    #[test]
    fn checks_last_to_first_move() {
        Edit::Move.verify(&json!({"base":65,"cursor":{"rev":66},"changes":[{"set":{"100000":{"priority":-1}},"edit":{"ops":[[0,99999,1],[0,0,99999]]}}]}),66,1);
    }
}
