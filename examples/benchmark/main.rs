//! Short, closed-loop benchmark. Run via the disposable benchmark workflow.
mod history;
mod memory;
mod metrics;
mod profile;
mod snapshot;
mod soak;
mod windows;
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
const WIDTH: usize = 96;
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

async fn flat(pool: &PgPool) -> PgSource {
    // Fail on any existing table. Never clear an existing database.
    sqlx::raw_sql(&format!("CREATE TABLE public.bench_orders(id bigint PRIMARY KEY, priority integer NOT NULL, status integer NOT NULL);
        INSERT INTO public.bench_orders SELECT n,n,0 FROM generate_series(1,{ROWS}) n;
        CREATE INDEX ON public.bench_orders(priority,id); ANALYZE public.bench_orders;"))
        .execute(pool).await.unwrap();
    PgSource::keyed("bench_changes", SELECT, "priority", None).unwrap()
}

async fn serve(mode: Option<history::Mode>, addr: &str) {
    let pool = pool().await;
    let source = if let Some(mode) = mode {
        history::setup(&pool, mode).await
    } else {
        flat(&pool).await
    };
    let source = if snapshot::verify_projection() {
        snapshot::project(source)
    } else {
        source
    };
    source
        .install_trigger(&pool, "public", "bench_orders")
        .await
        .unwrap();
    let start = Instant::now();
    let feed = source.start(&pool).await.unwrap();
    let app = Router::new().route("/orders", feed.route());
    let app = if snapshot::enabled() {
        snapshot::mount(app, feed)
    } else {
        app
    };
    let listener = TcpListener::bind(addr).await.unwrap();
    println!(
        "BENCH_READY load_ms={} port={}",
        start.elapsed().as_secs_f64() * 1000.,
        listener.local_addr().unwrap().port()
    );
    if addr != ADDR && std::env::var_os("BENCH_PROFILE").is_some() {
        axum::serve(profile::Traced(listener), app).await.unwrap();
    } else {
        axum::serve(listener, app).await.unwrap();
    }
}

#[derive(Clone, Copy)]
enum Edit {
    Status,
    History(history::Mode),
    Move,
    Mixed,
}
impl Edit {
    fn params(self, step: usize) -> (i64, i32) {
        match self {
            Self::Status | Self::History(_) => ((step * 7919 % ROWS + 1) as i64, step as i32),
            Self::Mixed => (1, -(step as i32)),
            Self::Move => ((ROWS + 1 - step) as i64, -(step as i32)),
        }
    }

    fn field(self) -> &'static str {
        match self {
            Self::Status | Self::History(_) | Self::Mixed => "status",
            Self::Move => "priority",
        }
    }

    fn verify(self, frame: &Value, rev: usize, step: usize) {
        assert_eq!(frame["base"], rev - 1);
        assert_eq!(frame["cursor"]["rev"], rev);
        assert_eq!(frame["changes"].as_array().unwrap().len(), 1);
        let change = &frame["changes"][0];
        let (id, value) = self.params(step);
        if matches!(self, Self::History(_)) {
            let group = history::owner(id as usize);
            assert_eq!(change["set"].as_object().unwrap().len(), 1);
            history::verify(&change["set"][group.to_string()]["history"], group, step);
            return;
        }
        if matches!(self, Self::Mixed) {
            if let Some(group) = change.get("set_many") {
                assert_eq!(change.as_object().unwrap().len(), 1);
                assert_eq!(group.as_object().unwrap().len(), 2);
                assert_eq!(group["fields"], json!({"status":value}));
                let ids = group["ids"].as_array().unwrap();
                assert_eq!(ids.len(), WIDTH);
                let mut seen = [false; WIDTH];
                for id in ids {
                    let text = id.as_str().unwrap();
                    let key: usize = text.parse().unwrap();
                    assert_eq!(text, key.to_string());
                    assert!((1..=WIDTH).contains(&key) && !seen[key - 1]);
                    seen[key - 1] = true;
                }
                return;
            }
            assert_eq!(change["set"].as_object().unwrap().len(), WIDTH);
            for key in 1..=WIDTH {
                assert_eq!(change["set"][key.to_string()]["status"], value);
            }
            return;
        }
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
    probe: Option<snapshot::Probe>,
}

impl Driver {
    async fn measure(&mut self, edit: Edit, rounds: usize, offset: usize) -> Value {
        let sql = format!(
            "UPDATE public.bench_orders SET {}=$1 WHERE id=$2",
            edit.field()
        );
        let mixed = matches!(edit, Edit::Mixed);
        let batch = std::env::var_os("BENCH_BATCH").is_some();
        let width = if mixed { WIDTH } else { 1 };
        let read_width = if matches!(edit, Edit::History(history::Mode::Full)) {
            history::OWNERS
        } else {
            width
        };
        let source = PgSource::keyed("bench_changes", SELECT, "priority", None).unwrap();
        let mut monitor = sqlx::postgres::PgListener::connect_with(&self.db)
            .await
            .unwrap();
        monitor.listen("bench_changes").await.unwrap();
        let mut samples = Vec::with_capacity(rounds * CLIENTS);
        let mut last = Vec::new();
        let mut snapshots = Vec::new();
        let mut publisher = Vec::with_capacity(rounds);
        let mut transaction = Vec::with_capacity(rounds);
        let mut first_client = Vec::with_capacity(rounds);
        let mut spread = Vec::with_capacity(rounds);
        let mut shared = 0usize;
        let mut bytes = 0usize;
        let mut seen = vec![0; CLIENTS];
        metrics::reset(&self.db).await;
        let before = self.resources.sample();
        for round in 1..=rounds {
            let step = round + offset;
            let (id, value) = edit.params(step);
            self.revision += 1;
            let start = Instant::now();
            if mixed {
                // The trigger and an application publisher both signal all IDs.
                let mut tx = self.db.begin().await.unwrap();
                let result = sqlx::query(
                    "UPDATE public.bench_orders SET status=$1 WHERE id BETWEEN 1 AND $2",
                )
                .bind(value)
                .bind(WIDTH as i64)
                .execute(&mut *tx)
                .await
                .unwrap();
                assert_eq!(result.rows_affected(), WIDTH as u64);
                let signals = Instant::now();
                if batch {
                    source.notify_ids(&mut *tx, 1..=WIDTH).await.unwrap();
                } else {
                    for key in 1..=WIDTH {
                        source.notify_id(&mut *tx, key).await.unwrap();
                    }
                }
                publisher.push(signals.elapsed());
                tx.commit().await.unwrap();
            } else {
                let result = sqlx::query(&sql)
                    .bind(value)
                    .bind(id)
                    .execute(&self.db)
                    .await
                    .unwrap();
                assert_eq!(result.rows_affected(), 1);
            }
            transaction.push(start.elapsed());
            let mut earliest = Duration::MAX;
            let mut worst = Duration::ZERO;
            for _ in 0..CLIENTS {
                let msg = self.rx.recv().await.unwrap();
                assert_ne!(seen[msg.client], round, "duplicate delivery");
                seen[msg.client] = round;
                edit.verify(&msg.frame, self.revision, step);
                if mixed && msg.frame["changes"][0].get("set_many").is_some() {
                    shared += 1;
                }
                let elapsed = msg.at.duration_since(start);
                samples.push(elapsed);
                earliest = earliest.min(elapsed);
                worst = worst.max(elapsed);
                bytes += msg.bytes;
            }
            last.push(worst);
            first_client.push(earliest);
            spread.push(worst - earliest);
            if let Some(probe) = &mut self.probe {
                snapshots.push(probe.check(edit, step, self.revision).await);
            }
        }
        let after = self.resources.sample();
        let usage = before.report(&after);
        // A separate commit on this channel would invalidate the feed.
        // Sync the observer instead, then count only committed hints.
        use sqlx::{Acquire, Connection};
        monitor.acquire().await.unwrap().ping().await.unwrap();
        let notifications = std::iter::from_fn(|| monitor.next_buffered()).count();
        assert_eq!(notifications, width * rounds);
        if mixed {
            tokio::time::sleep(Duration::from_millis(75)).await;
        }
        let snapshot_ms = (!snapshots.is_empty()).then(|| latency(&mut snapshots));
        // Receipts are timestamped before JSON parsing. Task completion
        // order on the channel can differ from socket receipt order.
        let phases = if mixed {
            json!({
                "publisher_calls_per_update": if batch { 1 } else { WIDTH },
                "publisher_ms":latency(&mut publisher),
                "transaction_ms":latency(&mut transaction),
                "first_client_ms":latency(&mut first_client),
                "first_to_last_ms":latency(&mut spread),
            })
        } else {
            json!({
                "statement_ms":latency(&mut transaction),
                "first_client_ms":latency(&mut first_client),
                "first_to_last_ms":latency(&mut spread),
            })
        };
        json!({"shared_deliveries":shared,"phases":phases,"snapshot_ms":snapshot_ms,"updates":rounds,"width":width,"notifications":notifications,"deliveries":samples.len(),"json_bytes":bytes,
            "delivery_ms":latency(&mut samples),"last_client_ms":latency(&mut last),
            "usage":usage,"sql":metrics::statements(&self.db,rounds,width,read_width).await})
    }
}

async fn run(mode: Option<history::Mode>, soak: Option<(u16, usize)>) {
    let grouped = mode.is_some();
    let db = pool().await;
    let resources = Resources::new();
    let url = match soak {
        Some((port, _)) => format!("ws://127.0.0.1:{port}/orders"),
        None => format!("ws://{ADDR}/orders"),
    };
    // Read and verify a real cold snapshot before sharing its resume cursor.
    let start = Instant::now();
    let (mut cold, _) = connect_async(url.as_str()).await.unwrap();
    let cold_upgrade = start.elapsed();
    cold.send(Message::text(r#"{"v":1}"#)).await.unwrap();
    let first = cold.next().await.unwrap().unwrap().into_text().unwrap();
    let cold_ms = start.elapsed().as_secs_f64() * 1000.;
    let size = first.len();
    let cursor = {
        let frame: Value = serde_json::from_str(&first).unwrap();
        let rows = frame["rows"].as_array().unwrap();
        assert_eq!(rows.len(), if grouped { history::OWNERS } else { ROWS });
        for (i, row) in rows.iter().enumerate() {
            assert_eq!(row["id"], (i + 1).to_string());
            if grouped {
                history::verify(&row["history"], i + 1, 0);
                continue;
            }
            assert_eq!(row["priority"], i + 1);
            assert_eq!(row["status"], 0);
        }
        frame["cursor"].clone()
    };
    drop(first);
    cold.close(None).await.unwrap();
    drop(cold);
    if std::env::var_os("BENCH_RECONNECT").is_some() {
        assert!(!grouped && !snapshot::enabled());
        memory::run(db, resources, cursor).await;
        return;
    }
    // Use the same client and hello on both builds. Older servers ignore
    // the capability and the verifier checks either wire representation.
    let mut hello = json!({"v":1,"cursor":cursor});
    if std::env::var_os("BENCH_SET_MANY").is_some() {
        hello["set_many"] = Value::Bool(true);
    }
    let hello = hello.to_string();
    let (tx, rx) = mpsc::channel(CLIENTS * 2);
    let before = resources.sample();
    // Exclude process sampling from the wall clock and keep the old join
    // resource report for comparison with earlier benchmark runs.
    let joining = Instant::now();
    // Keep the cold snapshot and existing short benchmark unchanged.
    let compact = soak.is_some() && std::env::var_os("BENCH_LEGACY_BUFFER").is_none();
    let results = stream::iter(0..CLIENTS)
        .map(|client| {
            let (url, hello, tx, cursor) = (&url, &hello, tx.clone(), &cursor);
            async move {
                let connect = Instant::now();
                let config = compact.then(soak::client_config);
                let (mut ws, _) =
                    tokio_tungstenite::connect_async_with_config(url.as_str(), config, false)
                        .await
                        .unwrap();
                let upgraded = Instant::now();
                ws.send(Message::text(hello.clone())).await.unwrap();
                let ack = ws.next().await.unwrap().unwrap().into_text().unwrap();
                let resumed = Instant::now();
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
                (ack.len(), upgraded - connect, resumed - upgraded)
            }
        })
        .buffer_unordered(48)
        .collect::<Vec<_>>()
        .await;
    let join_ms = joining.elapsed().as_secs_f64() * 1000.;
    drop(tx);
    let joined = before.report(&resources.sample());
    assert_eq!(results.len(), CLIENTS);
    let ack_bytes: usize = results.iter().map(|r| r.0).sum();
    let mut upgrades: Vec<_> = results.iter().map(|r| r.1).collect();
    let mut resumes: Vec<_> = results.iter().map(|r| r.2).collect();
    let startup = json!({"cold_upgrade_ms":cold_upgrade.as_secs_f64()*1000.,
        "join_ms":join_ms,"upgrade_ms":latency(&mut upgrades),"resume_ms":latency(&mut resumes)});
    let mut driver = Driver {
        db,
        resources,
        rx,
        revision: 0,
        probe: if snapshot::enabled() {
            Some(snapshot::Probe::connect(&cursor).await)
        } else {
            None
        },
    };
    if let Some((_, seconds)) = soak {
        soak::run(&mut driver, seconds, &url, &cursor, startup).await;
        return;
    }
    if let Some(mode) = mode {
        let _ = driver.measure(Edit::History(mode), 2, 0).await;
        let history = driver.measure(Edit::History(mode), 10, 2).await;
        let result = json!({"history":history,"rows":ROWS,"clients":CLIENTS,"owners":history::OWNERS,
            "cold_ms":cold_ms,"startup":startup,"cold_json_bytes":size,"join":joined,"hello_bytes":hello.len()*CLIENTS,
            "ack_bytes":ack_bytes});
        println!("BENCH_RESULT {result}");
        return;
    }
    if driver.probe.is_some() {
        let _ = driver.measure(Edit::Status, 2, 0).await;
        let status = driver.measure(Edit::Status, 10, 2).await;
        let reorder = driver.measure(Edit::Move, 5, 0).await;
        let mixed = driver.measure(Edit::Mixed, 5, 0).await;
        let result = json!({"rows":ROWS,"clients":CLIENTS,"cold_ms":cold_ms,"startup":startup,"cold_json_bytes":size,
            "status":status,"reorder":reorder,"mixed":mixed});
        println!("BENCH_RESULT {result}");
        return;
    }
    let _ = driver.measure(Edit::Status, 5, 0).await;
    let status = driver.measure(Edit::Status, 60, 5).await;
    let reorder = driver.measure(Edit::Move, 10, 0).await;
    let mixed = driver.measure(Edit::Mixed, 12, 0).await;
    let result = json!({"mixed":mixed,"rows":ROWS,"clients":CLIENTS,"cold_ms":cold_ms,"startup":startup,"cold_json_bytes":size,
        "join":joined,"hello_bytes":hello.len()*CLIENTS,"ack_bytes":ack_bytes,
        "status":status,"reorder":reorder});
    println!("BENCH_RESULT {result}");
}

#[tokio::main(worker_threads = 2)]
async fn main() {
    let mode = match std::env::var("BENCH_HISTORY").as_deref() {
        Err(std::env::VarError::NotPresent) => None,
        Ok("full") => Some(history::Mode::Full),
        Ok("incremental") => Some(history::Mode::Incremental),
        _ => panic!("invalid BENCH_HISTORY"),
    };
    assert!(mode.is_none() || !snapshot::enabled());
    match std::env::args().nth(1).as_deref() {
        Some("windows-serve") => windows::serve().await,
        Some("windows-clients") => timeout(Duration::from_secs(60), windows::run())
            .await
            .expect("window benchmark exceeded 60s"),
        Some("serve") => serve(mode, ADDR).await,
        Some("soak-serve") => serve(None, "127.0.0.1:0").await,
        Some("soak") => {
            let port = std::env::args().nth(2).unwrap().parse().unwrap();
            let seconds: usize = std::env::args().nth(3).unwrap().parse().unwrap();
            assert!((5..=86400).contains(&seconds) && seconds.is_multiple_of(5));
            timeout(
                Duration::from_secs(seconds as u64 + 90),
                run(None, Some((port, seconds))),
            )
            .await
            .expect("soak timed out");
        }
        Some("clients") => timeout(Duration::from_secs(60), run(mode, None))
            .await
            .expect("load test exceeded 60s"),
        _ => panic!("expected serve, clients, windows-serve or windows-clients"),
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
