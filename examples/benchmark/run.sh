#!/usr/bin/env bash
# Only run in the standalone benchmark workflow on a disposable Linux runner.
set -euo pipefail
[[ "${GITHUB_ACTIONS:-}" == true && "${RUNNER_OS:-}" == Linux ]]
ulimit -Sn 8192
echo "BENCH_HOST cpus=$(nproc) memory_kib=$(awk '/^MemTotal:/{print $2}' /proc/meminfo) rust=$(rustc --version)"
grep -m1 'model name' /proc/cpuinfo
bin=target/release/examples/benchmark
log="$RUNNER_TEMP/benchmark-server.log"
db=$(docker run -d --rm -p 127.0.0.1::5432 \
  -e POSTGRES_DB=deltasync_bench -e POSTGRES_PASSWORD=benchmark-only \
  postgres:18 -c shared_preload_libraries=pg_stat_statements)
cleanup() {
  if [[ -n "${BENCH_SERVER_PID:-}" ]]; then
    kill "$BENCH_SERVER_PID" 2>/dev/null || true
    cat "$log"
  fi
  docker rm -f "$db" >/dev/null
}
trap cleanup EXIT
for _ in {1..80}; do
  if docker exec "$db" pg_isready -h 127.0.0.1 -U postgres -d deltasync_bench >/dev/null; then
    break
  fi
  sleep 0.25
done
docker exec "$db" psql -v ON_ERROR_STOP=1 -U postgres -d deltasync_bench \
  -c 'CREATE EXTENSION pg_stat_statements' -c 'SELECT version()'
pg_pid=$(docker inspect -f '{{.State.Pid}}' "$db")
export BENCH_PG_CGROUP="/sys/fs/cgroup$(awk -F: '$1==0{print $3}' "/proc/$pg_pid/cgroup")"
test -r "$BENCH_PG_CGROUP/cpu.stat" && test -r "$BENCH_PG_CGROUP/memory.current" || exit 1
port=$(docker port "$db" 5432/tcp | cut -d: -f2)
export DELTASYNC_BENCH_URL="postgres://postgres:benchmark-only@127.0.0.1:$port/deltasync_bench"
"$bin" serve >"$log" 2>&1 &
export BENCH_SERVER_PID=$!
for _ in {1..150}; do
  kill -0 "$BENCH_SERVER_PID"
  if grep -q '^BENCH_READY' "$log"; then break; fi
  sleep 0.1
done
grep -q '^BENCH_READY' "$log"
timeout 65s "$bin" clients
