//! Paced, continuous load on the same sockets. Run via soak.py.
use super::*;
use std::collections::BTreeMap;

use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;

// Tungstenite clears up to read_buffer_size on each read attempt. A KiB fits
// the compact batch. This is a read chunk size, not a frame or message limit.
pub(super) fn client_config() -> WebSocketConfig {
    WebSocketConfig::default().read_buffer_size(1024)
}

const RATE: usize = 2;
const INTERVAL: usize = 30;

// Integer microseconds avoid storing every delivery or averaging quantiles.
#[derive(Default)]
struct Histogram(BTreeMap<u64, usize>);

impl Histogram {
    fn add(&mut self, elapsed: Duration) {
        *self.0.entry(elapsed.as_micros() as u64).or_default() += 1;
    }

    fn report(&self) -> Value {
        let n: usize = self.0.values().sum();
        assert!(n > 0);
        let ms = |p: usize| {
            let rank = (p * n).div_ceil(100);
            let mut count = 0;
            for (&us, &freq) in &self.0 {
                count += freq;
                if count >= rank {
                    return us as f64 / 1000.;
                }
            }
            unreachable!()
        };
        json!({"n":n,"p50":ms(50),"p95":ms(95),"p99":ms(99),"max":ms(100)})
    }
}

#[derive(Default)]
struct Stats {
    delivery: Histogram,
    last: Histogram,
    write: Histogram,
    bytes: usize,
}

impl Stats {
    fn report(&self) -> Value {
        json!({"delivery_ms":self.delivery.report(),"last_ms":self.last.report(),
               "write_ms":self.write.report(),"json_bytes":self.bytes})
    }
}

fn workload(rev: usize) -> (Edit, usize) {
    match rev % 10 {
        0 => (Edit::Mixed, rev),
        5 => (Edit::Move, rev / 10 + 1),
        _ => (Edit::Status, rev),
    }
}

async fn apply(db: &PgPool, edit: Edit, step: usize) -> usize {
    let (id, value) = edit.params(step);
    let (query, width) = match edit {
        Edit::Status => ("UPDATE public.bench_orders SET status=$1 WHERE id=$2", 1),
        Edit::Move => ("UPDATE public.bench_orders SET priority=$1 WHERE id=$2", 1),
        Edit::Mixed => (
            "UPDATE public.bench_orders SET status=$1 WHERE id BETWEEN 1 AND $2",
            WIDTH,
        ),
        _ => unreachable!(),
    };
    let end = if width == 1 { id } else { width as i64 };
    let result = sqlx::query(query)
        .bind(value)
        .bind(end)
        .execute(db)
        .await
        .unwrap();
    assert_eq!(result.rows_affected(), width as u64);
    width
}

// Re-read independently from PostgreSQL and a fresh WebSocket after timing.
async fn check_final(db: &PgPool, url: &str, epoch: &Value, rev: usize) {
    let sql = sqlx::query_as::<_, (i64, i32, i32)>(
        "SELECT id,priority,status FROM public.bench_orders ORDER BY priority,id",
    )
    .fetch_all(db)
    .await
    .unwrap();
    assert_eq!(sql.len(), ROWS);
    let (mut ws, _) = connect_async(url).await.unwrap();
    ws.send(Message::text(r#"{"v":1}"#)).await.unwrap();
    let reply = ws.next().await.unwrap().unwrap().into_text().unwrap();
    let frame: Value = serde_json::from_str(&reply).unwrap();
    assert_eq!(frame["cursor"]["epoch"], *epoch);
    assert_eq!(frame["cursor"]["rev"], rev);
    let rows = frame["rows"].as_array().unwrap();
    assert_eq!(rows.len(), ROWS);
    for (row, (id, priority, status)) in rows.iter().zip(sql) {
        assert_eq!(row["id"], id.to_string());
        assert_eq!(row["priority"], priority);
        assert_eq!(row["status"], status);
    }
}

pub(super) async fn run(d: &mut Driver, seconds: usize, url: &str, cursor: &Value, startup: Value) {
    let profile = std::env::var_os("BENCH_PROFILE").is_some();
    let mut seen = vec![0; CLIENTS];
    let mut all = Stats::default();
    let mut window = Stats::default();
    let mut rows = 0;
    let epoch = &cursor["epoch"];
    metrics::reset(&d.db).await;
    let first = d.resources.sample();
    let mut previous = d.resources.sample();
    println!(
        "SOAK {}",
        json!({"event":"start","clients":CLIENTS,"rows":ROWS,"seconds":seconds,
        "hz":RATE,"startup":startup,"initial":first.report(&previous)})
    );
    let start = Instant::now();
    let rounds = seconds * RATE;
    let mut lag = Duration::ZERO;
    for rev in 1..=rounds {
        let (edit, step) = workload(rev);
        let deadline = start + Duration::from_millis((rev * 1000 / RATE) as u64);
        tokio::time::sleep_until(deadline.into()).await;
        let wall_us = profile.then(profile::now_us);
        let sent = Instant::now();
        lag = lag.max(sent.saturating_duration_since(deadline));
        rows += apply(&d.db, edit, step).await;
        let write = sent.elapsed();
        let mut earliest = Duration::MAX;
        let mut last = Duration::ZERO;
        let receipts = async {
            for _ in 0..CLIENTS {
                let msg = d.rx.recv().await.expect("clients disconnected");
                assert_ne!(seen[msg.client], rev, "duplicate delivery");
                seen[msg.client] = rev;
                assert_eq!(msg.frame["cursor"]["epoch"], *epoch);
                edit.verify(&msg.frame, rev, step);
                let elapsed = msg.at.duration_since(sent);
                earliest = earliest.min(elapsed);
                last = last.max(elapsed);
                for stats in [&mut window, &mut all] {
                    stats.delivery.add(elapsed);
                    stats.bytes += msg.bytes;
                }
            }
        };
        timeout(Duration::from_secs(15), receipts)
            .await
            .expect("missing client delivery");
        for stats in [&mut window, &mut all] {
            stats.last.add(last);
            stats.write.add(write);
        }
        if let Some(wall) = wall_us {
            println!(
                "SOAK {}",
                json!({"event":"trace","revision":rev,"start_us":wall,
                "lag_us":sent.saturating_duration_since(deadline).as_micros(),
                "write_us":write.as_micros(),"first_read_us":earliest.as_micros(),
                "last_read_us":last.as_micros(),"checked_us":sent.elapsed().as_micros()})
            );
        }
        if rev.is_multiple_of(RATE * INTERVAL) || rev == rounds {
            let sample = d.resources.sample();
            let sql = metrics::checked_totals(&d.db, rev, rows, rows).await;
            println!(
                "SOAK {}",
                json!({"event":"sample","elapsed_s":start.elapsed().as_secs_f64(),
                "revision":rev,"sql_total":sql,"usage":previous.report(&sample),
                "window":window.report(),"max_lag_ms":lag.as_secs_f64()*1000.})
            );
            previous = sample;
            window = Stats::default();
            lag = Duration::ZERO;
        }
    }
    let elapsed = start.elapsed();
    let usage = first.report(&previous);
    assert!(elapsed >= Duration::from_secs(seconds as u64));
    check_final(&d.db, url, epoch, rounds).await;
    assert!(matches!(
        d.rx.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    println!(
        "SOAK {}",
        json!({"event":"complete","elapsed_s":elapsed.as_secs_f64(),
        "usage":usage,"revision":rounds,"verified_rows":ROWS,"totals":all.report()})
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn small_read_chunks_still_accept_larger_frames() {
        use tokio_tungstenite::tungstenite::{Message, WebSocket, protocol::Role};
        let expected = Message::text("a".repeat(8192));
        let mut bytes = std::io::Cursor::new(Vec::new());
        WebSocket::from_raw_socket(&mut bytes, Role::Server, None)
            .send(expected.clone())
            .unwrap();
        bytes.set_position(0);
        let mut socket = WebSocket::from_raw_socket(bytes, Role::Client, Some(client_config()));
        assert_eq!(socket.read().unwrap(), expected);
    }

    #[test]
    fn ranks_count_repeated_samples() {
        let mut h = Histogram::default();
        for _ in 0..99 {
            h.add(Duration::from_micros(1200));
        }
        h.add(Duration::from_millis(25));
        let r = h.report();
        assert_eq!(r["n"], 100);
        assert_eq!(r["p99"], 1.2);
        assert_eq!(r["max"], 25.);
    }
    #[test]
    fn thirty_minutes_keep_moves_unique_and_touch_the_expected_rows() {
        let mut counts = [0; 3];
        for rev in 1..=1800 * RATE {
            let (edit, step) = workload(rev);
            match edit {
                Edit::Status => counts[0] += 1,
                Edit::Move => {
                    counts[1] += 1;
                    assert_eq!(step, counts[1]);
                }
                Edit::Mixed => counts[2] += 1,
                _ => unreachable!(),
            }
        }
        assert_eq!(counts, [2880, 360, 360]);
        assert_eq!(counts[0] + counts[1] + counts[2] * WIDTH, 37800);
    }
}
