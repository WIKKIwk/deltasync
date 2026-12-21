use serde_json::{Value, json};
use sqlx::PgPool;
use std::{
    fs,
    path::PathBuf,
    process::Command,
    time::{Duration, Instant},
};

pub fn latency(samples: &mut [Duration]) -> Value {
    samples.sort_unstable();
    let ms = |p: usize| samples[(samples.len() * p).div_ceil(100) - 1].as_secs_f64() * 1000.;
    json!({"n":samples.len(),"p50":ms(50),"p95":ms(95),"p99":ms(99),"max":ms(100)})
}

fn field(s: &str, key: &str) -> u64 {
    s.lines()
        .find_map(|line| {
            let mut parts = line.split_whitespace();
            (parts.next()? == key).then(|| parts.next().unwrap().parse().unwrap())
        })
        .unwrap()
}

struct Process {
    cpu_seconds: f64,
    rss_kib: u64,
    high_water_kib: u64,
}

#[cfg(any(not(target_os = "macos"), test))]
fn ticks(stat: &str) -> u64 {
    // comm can contain spaces and ')'. The first remaining column is field 3.
    stat.rsplit_once(')')
        .unwrap()
        .1
        .split_whitespace()
        .skip(11)
        .take(2)
        .map(|v| v.parse::<u64>().unwrap())
        .sum()
}

impl Process {
    #[cfg(target_os = "macos")]
    fn read(pid: u32, _: f64) -> Self {
        let result = Command::new("ps")
            .args(["-p", &pid.to_string(), "-o", "time=,rss="])
            .output()
            .unwrap();
        let line = String::from_utf8(result.stdout).unwrap();
        let mut parts = line.split_whitespace();
        let cpu_seconds = parts
            .next()
            .unwrap()
            .split(':')
            .fold(0., |n, s| n * 60. + s.parse::<f64>().unwrap());
        Self {
            cpu_seconds,
            rss_kib: parts.next().unwrap().parse().unwrap(),
            high_water_kib: 0,
        }
    }

    #[cfg(not(target_os = "macos"))]
    fn read(pid: u32, hz: f64) -> Self {
        let read = |name| fs::read_to_string(format!("/proc/{pid}/{name}")).unwrap();
        let status = read("status");
        Self {
            cpu_seconds: ticks(&read("stat")) as f64 / hz,
            rss_kib: field(&status, "VmRSS:"),
            high_water_kib: field(&status, "VmHWM:"),
        }
    }

    fn report(&self, end: &Self, seconds: f64) -> Value {
        json!({"cpu_pct":100.*(end.cpu_seconds-self.cpu_seconds)/seconds,
               "rss_mib":end.rss_kib as f64/1024.,"peak_mib":(end.high_water_kib != 0).then_some(end.high_water_kib as f64/1024.)})
    }
}

pub struct Resources {
    pid: u32,
    hz: f64,
    pg: Option<PathBuf>,
}

impl Resources {
    pub fn new() -> Self {
        let hz = Command::new("getconf").arg("CLK_TCK").output().unwrap();
        Self {
            pid: std::env::var("BENCH_SERVER_PID").unwrap().parse().unwrap(),
            hz: String::from_utf8(hz.stdout)
                .unwrap()
                .trim()
                .parse()
                .unwrap(),
            pg: std::env::var_os("BENCH_PG_CGROUP").map(PathBuf::from),
        }
    }

    pub fn server_mib(&self) -> f64 {
        Process::read(self.pid, self.hz).rss_kib as f64 / 1024.
    }

    pub fn sample(&self) -> Sample {
        let db = self.pg.as_ref().map(|dir| {
            let read = |name| fs::read_to_string(dir.join(name)).unwrap();
            (
                field(&read("cpu.stat"), "usage_usec"),
                read("memory.current").trim().parse::<u64>().unwrap(),
            )
        });
        Sample {
            time: Instant::now(),
            server: Process::read(self.pid, self.hz),
            clients: Process::read(std::process::id(), self.hz),
            db,
        }
    }
}

pub struct Sample {
    time: Instant,
    server: Process,
    clients: Process,
    db: Option<(u64, u64)>,
}

impl Sample {
    pub fn report(&self, end: &Self) -> Value {
        let seconds = end.time.duration_since(self.time).as_secs_f64();
        json!({"seconds":seconds,"server":self.server.report(&end.server,seconds),
            "generator":self.clients.report(&end.clients,seconds),
            "postgres":self.db.zip(end.db).map(|((a,_),(b,bytes))|json!({"cpu_pct":(b-a) as f64/10000./seconds,
            "cgroup_mib":bytes as f64/1048576.}))})
    }
}

// The benchmark owns a fresh PostgreSQL instance. Only reset its own database.
pub async fn reset(pool: &PgPool) {
    sqlx::query("SELECT pg_stat_statements_reset(0::oid, oid, 0::bigint) FROM pg_database WHERE datname = 'deltasync_bench'")
        .execute(pool).await.unwrap();
}

pub async fn statements(pool: &PgPool, count: usize, width: usize, read_width: usize) -> Value {
    checked_totals(pool, count, count * width, count * read_width).await
}

pub async fn checked_totals(pool: &PgPool, count: usize, written: usize, received: usize) -> Value {
    let data: Value = sqlx::query_scalar(
        r#"
    SELECT jsonb_object_agg(kind, to_jsonb(s) - 'kind') FROM (
        SELECT CASE WHEN query LIKE 'UPDATE %' THEN 'write' ELSE 'read' END kind,
               sum(calls) calls, sum(rows) rows, sum(total_exec_time) exec_ms,
               sum(shared_blks_hit) hits, sum(shared_blks_read) reads, sum(wal_bytes) wal_bytes
        FROM pg_stat_statements
        WHERE dbid = (SELECT oid FROM pg_database WHERE datname=current_database())
          AND toplevel AND query LIKE '%bench_orders%'
          AND (query LIKE 'SELECT to_jsonb(%' OR query LIKE 'UPDATE %')
        GROUP BY 1
    ) s"#,
    )
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(data["write"]["calls"], count, "{data}");
    assert_eq!(data["write"]["rows"], written, "{data}");
    assert_eq!(data["read"]["calls"], count, "{data}");
    assert_eq!(data["read"]["rows"], received, "{data}");
    data
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn nearest_rank() {
        let mut values: Vec<_> = (1..=100).rev().map(Duration::from_millis).collect();
        let result = latency(&mut values);
        assert_eq!(result["p50"], 50.);
        assert_eq!(result["p99"], 99.);
        assert_eq!(result["max"], 100.);
    }

    #[test]
    fn parses_linux_counters() {
        assert_eq!(
            ticks("90 (worker ) thread) R 4 5 6 7 8 9 10 11 12 13 34 56 16"),
            90
        );
        assert_eq!(field("VmHWM:  23 kB\nVmRSS:  12 kB", "VmRSS:"), 12);
        assert_eq!(field("usage_usec 125\nuser_usec 61", "usage_usec"), 125);
    }
}
