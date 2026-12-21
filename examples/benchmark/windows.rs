//! Equal-work comparison: two 50k views, same writers, routes and readers.
use super::*;
use deltasync::Windows;
use tokio_tungstenite::{connect_async_with_config, tungstenite::protocol::WebSocketConfig};

const NAMES: [&str; 2] = ["left", "right"];
const HALF: usize = ROWS / 2;
const ROUNDS: usize = 20;
fn source(side: usize) -> PgSource {
    let range = if side == 0 { "<=" } else { ">" };
    PgSource::keyed(
        NAMES[side],
        &format!("{SELECT} WHERE id {range} {HALF}"),
        "priority",
        None,
    )
    .unwrap()
}

pub async fn serve() {
    let db = pool().await;
    flat(&db).await;
    let start = Instant::now();
    let left = source(0).start(&db).await.unwrap();
    let right = source(1).start(&db).await.unwrap();
    let app = Router::new()
        .route("/left", left.route())
        .route("/right", right.route())
        .route(
            "/windows",
            Windows::new()
                .with("left", left)
                .with("right", right)
                .route(),
        );
    let listener = TcpListener::bind(ADDR).await.unwrap();
    println!(
        "BENCH_READY load_ms={}",
        start.elapsed().as_secs_f64() * 1000.
    );
    axum::serve(listener, app).await.unwrap();
}

// None is a shared transport. A physical socket is read by one task.
fn unpack(side: Option<usize>, text: &str) -> (usize, &str) {
    if let Some(side) = side {
        return (side, text);
    }
    let (tag, body) = text.split_once('\n').unwrap();
    (
        match tag {
            "1" => 0,
            "2" => 1,
            _ => panic!("unexpected tag"),
        },
        body,
    )
}

struct Arrival {
    index: usize,
    side: usize,
    at: Instant,
    bytes: usize,
    frame: Value,
}

async fn join(
    index: usize,
    side: Option<usize>,
    cursors: &[Value],
    tx: mpsc::Sender<Arrival>,
    paired: bool,
) {
    let route = side.map_or("windows", |i| NAMES[i]);
    let config = WebSocketConfig::default().read_buffer_size(512);
    use tokio_tungstenite::tungstenite::{
        client::IntoClientRequest, http::header::SEC_WEBSOCKET_PROTOCOL,
    };
    let mut request = format!("ws://{ADDR}/{route}")
        .into_client_request()
        .unwrap();
    if paired {
        request.headers_mut().insert(
            SEC_WEBSOCKET_PROTOCOL,
            "deltasync.resume.v1".parse().unwrap(),
        );
    }
    let (mut socket, response) = connect_async_with_config(request, Some(config), false)
        .await
        .unwrap();
    if paired {
        assert_eq!(
            response.headers()[SEC_WEBSOCKET_PROTOCOL],
            "deltasync.resume.v1"
        );
    }
    if paired {
        let opens = [0, 1].map(|i| {
            (
                i + 1,
                NAMES[i],
                &cursors[i]["epoch"],
                &cursors[i]["rev"],
                true,
            )
        });
        socket
            .send(Message::text(serde_json::to_string(&opens).unwrap()))
            .await
            .unwrap();
    } else {
        for (i, cursor) in cursors.iter().enumerate() {
            if side.is_some_and(|s| s != i) {
                continue;
            }
            let mut hello = json!({"v":1,"cursor":cursor,"set_many":true});
            if side.is_none() {
                hello["op"] = json!("open");
                hello["id"] = json!(i + 1);
                hello["window"] = json!(NAMES[i]);
            }
            socket.send(Message::text(hello.to_string())).await.unwrap();
        }
    }
    let mut acked = [false; 2];
    for _ in 0..if side.is_some() { 1 } else { 2 } {
        let msg = socket.next().await.unwrap().unwrap().into_text().unwrap();
        let (i, data) = unpack(side, &msg);
        let frame: Value = serde_json::from_str(data).unwrap();
        assert!(!acked[i]);
        acked[i] = true;
        assert_eq!(frame["changes"], json!([]));
        assert_eq!(frame["cursor"], cursors[i]);
    }
    tokio::spawn(async move {
        while let Some(msg) = socket.next().await {
            match msg.unwrap() {
                Message::Text(text) => {
                    let at = Instant::now();
                    let (side, body) = unpack(side, &text);
                    let frame = serde_json::from_str(body).unwrap();
                    if tx
                        .send(Arrival {
                            index,
                            side,
                            at,
                            bytes: text.len(),
                            frame,
                        })
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
                Message::Ping(_) => socket.flush().await.unwrap(),
                _ => panic!("unexpected frame"),
            }
        }
    });
}

struct Driver {
    db: PgPool,
    resources: Resources,
    readers: usize,
    rx: mpsc::Receiver<Arrival>,
    cursors: Vec<Value>,
    revisions: [usize; 2],
}
impl Driver {
    async fn measure(&mut self, width: usize, rounds: usize) -> Value {
        let sources = [source(0), source(1)];
        let mut samples = Vec::new();
        let mut last = Vec::new();
        let mut bytes = 0;
        let mut seen = vec![[0; 2]; self.readers];
        metrics::reset(&self.db).await;
        let before = self.resources.sample();
        for n in 1..=rounds {
            let start = Instant::now();
            let mut tx = self.db.begin().await.unwrap();
            for (side, source) in sources.iter().enumerate().take(width) {
                self.revisions[side] += 1;
                let id = (side * HALF + 1) as i64;
                let updated = sqlx::query("UPDATE public.bench_orders SET status=$1 WHERE id=$2")
                    .bind(self.revisions[side] as i32)
                    .bind(id)
                    .execute(&mut *tx)
                    .await
                    .unwrap();
                assert_eq!(updated.rows_affected(), 1);
                source.notify_id(&mut *tx, id).await.unwrap();
            }
            tx.commit().await.unwrap();
            let mut max = Duration::ZERO;
            for _ in 0..width * self.readers {
                let Arrival {
                    index,
                    side,
                    at,
                    bytes: len,
                    frame,
                } = self.rx.recv().await.unwrap();
                assert!(
                    side < width && seen[index][side] != n,
                    "unexpected or repeated delivery"
                );
                seen[index][side] = n;
                let rev = self.revisions[side];
                assert_eq!(frame["cursor"]["epoch"], self.cursors[side]["epoch"]);
                assert_eq!(frame["cursor"]["rev"], rev);
                assert_eq!(frame["base"], rev - 1);
                assert_eq!(
                    frame["changes"],
                    json!([{"set":{(side*HALF+1).to_string():{"status":rev}}}])
                );
                let duration = at.duration_since(start);
                max = max.max(duration);
                samples.push(duration);
                bytes += len;
            }
            last.push(max);
        }
        let usage = before.report(&self.resources.sample());
        json!({"deliveries":samples.len(),"delivery_ms":latency(&mut samples),"last_ms":latency(&mut last),
        "text_bytes":bytes,"usage":usage,"sql":metrics::statements(&self.db,width*rounds,1,1).await})
    }
}

pub async fn run() {
    let (shared, readers, paired) = match std::env::var("BENCH_WINDOWS").as_deref() {
        Ok("shared") => (true, CLIENTS, false),
        Ok("resume") => (true, CLIENTS, true),
        Ok("separate") => (false, CLIENTS, false),
        Ok("equal-sockets") => (false, CLIENTS / 2, false),
        _ => panic!("expected BENCH_WINDOWS=shared, resume, separate or equal-sockets"),
    };
    let db = pool().await;
    let resources = Resources::new();
    // Obtain and validate identical initial images through plain routes.
    // Timed subscribers resume these cursors in either configuration.
    let mut cursors = Vec::new();
    for (side, name) in NAMES.iter().enumerate() {
        let (mut socket, _) = connect_async(format!("ws://{ADDR}/{name}")).await.unwrap();
        socket.send(Message::text(r#"{"v":1}"#)).await.unwrap();
        let text = socket.next().await.unwrap().unwrap().into_text().unwrap();
        let frame: Value = serde_json::from_str(&text).unwrap();
        let rows = frame["rows"].as_array().unwrap();
        assert_eq!(rows.len(), HALF);
        for (i, row) in rows.iter().enumerate() {
            let id = side * HALF + i + 1;
            assert_eq!(row["id"], id.to_string());
            assert_eq!(row["priority"], id);
            assert_eq!(row["status"], 0);
        }
        cursors.push(frame["cursor"].clone());
        socket.close(None).await.unwrap();
    }
    assert_ne!(cursors[0]["epoch"], cursors[1]["epoch"]);
    let (tx, rx) = mpsc::channel(readers * 4);
    let sockets = if shared { readers } else { readers * 2 };
    let before = resources.sample();
    let start = Instant::now();
    stream::iter(0..sockets)
        .map(|i| {
            let (index, side) = if shared {
                (i, None)
            } else {
                (i / 2, Some(i % 2))
            };
            join(index, side, &cursors, tx.clone(), paired)
        })
        .buffer_unordered(48)
        .collect::<Vec<_>>()
        .await;
    let join_ms = start.elapsed().as_secs_f64() * 1000.;
    let joined = before.report(&resources.sample());
    drop(tx);
    let mut driver = Driver {
        db,
        resources,
        readers,
        rx,
        cursors,
        revisions: [0, 0],
    };
    driver.measure(2, 2).await;
    let one = driver.measure(1, ROUNDS).await;
    let both = driver.measure(2, ROUNDS).await;
    println!(
        "BENCH_RESULT {}",
        json!({"rows":ROWS,"sockets":sockets,"readers":readers,"windows":readers*2,
    "shared":shared,"paired":paired,"join_ms":join_ms,"joined":joined,"one":one,"both":both,"revisions":driver.revisions})
    );
}
