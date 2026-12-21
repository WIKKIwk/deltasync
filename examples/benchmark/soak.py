"""Run the paced benchmark against a private, disposable PostgreSQL cluster."""
import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import resource
import signal
import subprocess as sp
import tempfile
import time

ROOT = Path(__file__).resolve().parents[2]


def pg_sample(parent, previous):
    # Count only the test postmaster and its children. RSS includes shared pages.
    children = sp.check_output(["pgrep", "-P", parent], text=True).split()
    lines = sp.check_output(["ps", "-p", ",".join([parent] + children),
                             "-o", "pid=,time=,rss="], text=True)
    cpu = {}
    kib = 0
    for line in lines.splitlines():
        pid, elapsed, rss = line.split()
        seconds = 0.0
        for part in elapsed.split(":"):
            seconds = seconds * 60 + float(part)
        cpu[pid] = seconds
        kib += int(rss)
    now = time.monotonic()
    pct = None
    if previous:
        start, before = previous
        delta = sum(value - before.get(pid, 0) for pid, value in cpu.items())
        pct = 100 * delta / (now - start)
    return (now, cpu), {"rss_mib": kib / 1024, "cpu_pct": pct}


def stop(child):
    if child is not None and child.poll() is None:
        child.terminate()
        try:
            child.wait(timeout=5)
        except sp.TimeoutExpired:
            child.kill()
            child.wait()


def interrupt(signum, frame):
    raise RuntimeError(f"interrupted by signal {signum}")


def trace(event, server, driver):
    rev, first, last, pings = map(int, server.stdout.readline().split())
    if rev != event["revision"]:
        raise RuntimeError("server and driver traces disagree")
    event["pings"] = pings
    event["first_send_us"] = first - event["start_us"]
    event["last_send_us"] = last - event["start_us"]
    if os.uname().sysname == "Darwin":
        procs = {server.pid: "server", driver.pid: "generator"}
        lines = sp.check_output(["ps", "-p", f"{server.pid},{driver.pid}",
                                 "-o", "pid=,rss=,pagein="], text=True)
        for line in lines.splitlines():
            pid, kib, pages = map(int, line.split())
            event[procs[pid]] = {"rss_mib": kib / 1024, "pageins": pages}
        for line in sp.check_output(["vm_stat"], text=True).splitlines():
            key, _, count = line.partition(":")
            if key in ("Swapins", "Swapouts", "Decompressions", "Compressions"):
                event[key.lower()] = int(count.strip().rstrip("."))


def run(binary, directory, seconds, profile, legacy_buffer):
    env = {k: v for k, v in os.environ.items()
           if not k.startswith(("PG", "BENCH_", "DELTASYNC_", "DATABASE_URL"))}
    data = directory / "data"
    port = "55496"
    auth = ["-h", directory, "-p", port, "-U", "soak"]
    database = "deltasync_bench"

    def command(*args):
        return sp.check_output(args, env=env, text=True).strip()

    def pg_ctl(*args):
        command("pg_ctl", "-D", data, "-l", directory / "pg.log", "-w", "-t", "20", *args)

    command("initdb", "-D", data, "-U", "soak", "-A", "trust", "--locale=C", "-E", "UTF8")
    with (data / "postgresql.conf").open("a") as file:
        file.write(f"""
listen_addresses = ''
unix_socket_directories = '{directory}'
port = {port}
shared_preload_libraries = 'pg_stat_statements'
""")
    driver = server = None
    signal.alarm(seconds + 130)
    try:
        pg_ctl("start")
        parent = (data / "postmaster.pid").read_text().splitlines()[0]
        psql = ["psql", "-XAtw", *auth, "-v", "ON_ERROR_STOP=1"]
        actual = command(*psql, "-d", "postgres", "-c", "SHOW data_directory")
        if Path(actual).resolve() != data.resolve():
            raise RuntimeError("unexpected database directory")
        command("createdb", *auth, database)
        command(*psql, "-d", database, "-c", "CREATE EXTENSION pg_stat_statements")
        env["DELTASYNC_BENCH_URL"] = f"postgresql://soak@localhost:{port}/{database}?host={directory}"
        env["BENCH_SET_MANY"] = "1"
        if legacy_buffer:
            env["BENCH_LEGACY_BUFFER"] = "1"
        if profile:
            env["BENCH_PROFILE"] = "1"
        server = sp.Popen([binary, "soak-serve"], stdout=sp.PIPE, env=env, text=True)
        ready = server.stdout.readline()
        if not ready.startswith("BENCH_READY "):
            raise RuntimeError("server failed to start")
        info = dict(entry.split("=") for entry in ready.split()[1:])
        env["BENCH_SERVER_PID"] = str(server.pid)
        driver = sp.Popen([binary, "soak", info["port"], str(seconds)],
                          stdout=sp.PIPE, env=env, text=True)
        previous = None
        complete = False
        for line in driver.stdout:
            event = json.loads(line.removeprefix("SOAK "))
            event["utc"] = datetime.now(timezone.utc).isoformat(timespec="milliseconds")
            if event["event"] == "trace":
                trace(event, server, driver)
            elif event["event"] == "complete":
                complete = True
            else:
                previous, pg = pg_sample(parent, previous)
                if event["event"] == "start":
                    event["legacy_buffer"] = legacy_buffer
                    event["startup"]["load_ms"] = float(info["load_ms"])
                    event["initial"]["postgres"] = pg
                else:
                    event["usage"]["postgres"] = pg
            print(json.dumps(event, separators=(",", ":")), flush=True)
        if driver.wait() or not complete or server.poll() is not None:
            raise RuntimeError("incomplete run")
    finally:
        signal.alarm(0)
        stop(driver)
        stop(server)
        if (data / "postmaster.pid").exists():
            pg_ctl("stop", "-m", "fast")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seconds", type=int, default=1800)
    parser.add_argument("--profile", action="store_true", help="record one server/client trace per revision")
    parser.add_argument("--legacy-buffer", action="store_true", help="use the original client read buffer for A/B tests")
    args = parser.parse_args()
    if not 5 <= args.seconds <= 86400 or args.seconds % 5:
        parser.error("seconds must be a multiple of 5 between 5 and 86400")
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    if soft != resource.RLIM_INFINITY and soft < 8192:
        resource.setrlimit(resource.RLIMIT_NOFILE, (8192, hard))
    sp.run(["cargo", "build", "--release", "--locked", "--features", "postgres",
            "--example", "benchmark"], cwd=ROOT, check=True)
    target = ROOT / os.environ.get("CARGO_TARGET_DIR", "target")
    signal.signal(signal.SIGTERM, interrupt)
    signal.signal(signal.SIGALRM, interrupt)
    with tempfile.TemporaryDirectory(prefix="ds-soak-", dir="/tmp") as tmp:
        run(target / "release/examples/benchmark", Path(tmp), args.seconds, args.profile, args.legacy_buffer)
