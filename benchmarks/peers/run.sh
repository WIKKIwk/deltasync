#!/usr/bin/env bash
set -euo pipefail
[[ "${GITHUB_ACTIONS:-}" == true && "${RUNNER_OS:-}" == Linux ]]
db_image=supabase/postgres:17.6.1.136
electric_image=electricsql/electric:1.8.1
realtime_image=supabase/realtime:v2.177.1
for image in "$db_image" "$electric_image" "$realtime_image" ubuntu:24.04; do
  docker pull -q "$image"
  docker image inspect -f '{{index .RepoDigests 0}}' "$image"
done
nproc
grep -m1 'model name' /proc/cpuinfo
grep MemTotal /proc/meminfo

run_case() (
  set -euo pipefail
  local kind=$1 db service="" database=postgres
  echo "Starting $kind"
  db=$(docker run -d --network none --shm-size 1g -e POSTGRES_PASSWORD=postgres \
    -e POSTGRES_HOST=/var/run/postgresql "$db_image" postgres \
    -c config_file=/etc/postgresql/postgresql.conf -c wal_level=logical)
  cleanup() {
    if [[ $? != 0 ]]; then
      docker logs --tail 14 "$db" 2>&1 | cut -c1-300
      if [[ -n $service ]]; then docker logs --tail 40 "$service" 2>&1 | cut -c1-400; fi
    fi
    if [[ -n $service ]]; then docker rm -fv "$service" >/dev/null; fi
    docker rm -fv "$db" >/dev/null
  }
  trap cleanup EXIT
  sql() {
    docker exec -i -e PGPASSWORD=postgres "$db" psql -X -v ON_ERROR_STOP=1 \
      -h 127.0.0.1 -U supabase_admin -d "$database" "$@"
  }
  for _ in {1..60}; do
    if sql -Atc 'SELECT version()' 2>/dev/null; then break; fi
    sleep 1
  done
  local net=(--network "container:$db" --ulimit nofile=65536:65536)
  if [[ $kind == delta ]]; then
    sql -c 'CREATE DATABASE deltasync_bench'
    database=deltasync_bench
  else
    sql <<'SQL'
CREATE TABLE public.bench_orders(id bigint PRIMARY KEY, priority integer NOT NULL, status integer NOT NULL);
INSERT INTO public.bench_orders SELECT n,n,0 FROM generate_series(1,100000) n;
CREATE INDEX ON public.bench_orders(priority,id);
ANALYZE public.bench_orders;
SQL
  fi
  sql -c 'CREATE EXTENSION IF NOT EXISTS pg_stat_statements'
  local url="postgresql://supabase_admin:postgres@127.0.0.1:5432/$database?sslmode=disable"
  local secret
  secret=$(openssl rand -hex 32)
  case $kind in
    supabase)
      sql <<'SQL'
CREATE SCHEMA IF NOT EXISTS _realtime;
DO $$ BEGIN
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname='supabase_realtime_admin') THEN
    CREATE ROLE supabase_realtime_admin NOINHERIT NOLOGIN;
  END IF;
END $$;
ALTER ROLE supabase_realtime_admin SET search_path=public,extensions,realtime;
GRANT CREATE ON DATABASE postgres TO supabase_realtime_admin;
GRANT SET ON PARAMETER log_min_messages TO supabase_realtime_admin;
GRANT anon,authenticated,service_role TO supabase_realtime_admin;
GRANT CREATE,USAGE ON SCHEMA public,_realtime TO supabase_realtime_admin;
GRANT USAGE ON SCHEMA extensions,auth TO supabase_realtime_admin;
GRANT ALL ON SCHEMA realtime TO supabase_realtime_admin;
CREATE OR REPLACE FUNCTION auth.jwt() RETURNS jsonb LANGUAGE sql STABLE AS $$
  SELECT nullif(current_setting('request.jwt.claims', true),'')::jsonb
$$;
GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA auth TO supabase_realtime_admin;
GRANT SELECT ON public.bench_orders TO anon;
ALTER PUBLICATION supabase_realtime ADD TABLE public.bench_orders;
SQL
      service=$(docker run -d "${net[@]}" -e PORT=4000 -e DB_HOST=127.0.0.1 -e DB_PORT=5432 \
        -e DB_USER=supabase_admin -e DB_PASSWORD=postgres -e DB_NAME=postgres \
        -e 'DB_AFTER_CONNECT_QUERY=SET search_path TO _realtime' -e DB_ENC_KEY=supabaserealtime \
        -e API_JWT_SECRET="$secret" -e METRICS_JWT_SECRET="$secret" -e SECRET_KEY_BASE="$secret" \
        -e 'ERL_AFLAGS=-proto_dist inet_tcp' -e GEN_RPC_SOCKET_IP=127.0.0.1 \
        -e CLUSTER_STRATEGIES='' -e APP_NAME=realtime -e SEED_SELF_HOST=true \
        -e TENANT_MAX_CONCURRENT_USERS=5000 -e TENANT_MAX_JOINS_PER_SECOND=10000 \
        -e TENANT_MAX_EVENTS_PER_SECOND=1000000 -e TENANT_MAX_BYTES_PER_SECOND=500000000 \
        "$realtime_image")
      for _ in {1..45}; do
        if docker exec "$service" curl -fsS -H 'Host: realtime-dev.localhost' http://127.0.0.1:4000/api/ping 2>/dev/null; then break; fi
        sleep 1
      done
      sql -c 'SELECT external_id,max_concurrent_users FROM _realtime.tenants'
      ;;
    electric)
      service=$(docker run -d "${net[@]}" -e DATABASE_URL="$url" -e ELECTRIC_INSECURE=true \
        -e ELECTRIC_TELEMETRY=false -e ELECTRIC_DATABASE_USE_IPV6=false "$electric_image")
      ;;
    delta)
      service=$(docker run -d "${net[@]}" -e DELTASYNC_BENCH_URL="$url" \
        -v "$PWD/target/release/examples/benchmark:/server:ro" ubuntu:24.04 /server serve)
      ;;
  esac
  sleep 5
  docker logs "$service" 2>&1 |tail -10 |cut -c1-250
  [[ $(docker inspect -f '{{.State.Running}}' "$service") == true ]]
  URL="$url" JWT_SECRET="$secret" timeout 180 python3 benchmarks/peers/collect.py "$kind" "$service" "$db"
)
mkdir -p "$RUNNER_TEMP/results"
cargo build --locked --release --features postgres --example benchmark
case "$TRIAL" in
  1) order=(delta electric supabase); loads=(100 1000 2000) ;;
  2) order=(electric supabase delta); loads=(1000 2000 100) ;;
  3) order=(supabase delta electric); loads=(2000 100 1000) ;;
  *) exit 2 ;;
esac
for CLIENTS in "${loads[@]}"; do
  export CLIENTS
  echo "Trial $TRIAL, $CLIENTS subscribers"
  for kind in "${order[@]}"; do
    run_case "$kind"
  done
done
