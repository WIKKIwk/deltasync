"""Run only against a private, disposable Unix-socket PostgreSQL cluster."""
import os
from pathlib import Path
import resource
import signal
import subprocess as sp
import tempfile

ROOT = Path(__file__).resolve().parents[2]


def stop(process):
    if process is not None and process.poll() is None:
        process.kill()
        process.wait(timeout=10)


def run(directory, binary):
    data = directory / "data"
    log = directory / "postgres.log"
    server = driver = probe = None

    def pg(*args):
        sp.run(["pg_ctl", "-D", data, "-l", log, "-w", "-t", "15", *args],
               check=True, stdout=sp.DEVNULL, timeout=20)

    sp.run(["initdb", "-D", data, "-U", "chaos", "-A", "trust",
            "--locale=C", "-E", "UTF8"], check=True, stdout=sp.DEVNULL)
    # Nothing listens on TCP. Only the owner can enter the new 0700 directory.
    with (data / "postgresql.conf").open("a") as f:
        f.write(f"\nlisten_addresses = ''\nunix_socket_directories = '{directory}'\n")
    try:
        pg("start")
        driver = sp.Popen([binary, "clients", directory], stdin=sp.PIPE,
                          stdout=sp.PIPE, text=True)
        port = "0"
        for line in driver.stdout:
            command = line.strip()
            reply = "ok"
            if command == "start":
                if server is not None:
                    raise RuntimeError("server already running")
                server = sp.Popen([binary, "serve", directory, port],
                                  stdout=sp.PIPE, text=True)
                port = str(int(server.stdout.readline()))
                reply = port
            elif command in ("cache", "database", "server"):
                if command == "cache":
                    probe = sp.Popen(["dart", "run", "tool/chaos.dart", port, directory],
                                     cwd="dart", stdin=sp.PIPE, stdout=sp.PIPE, text=True)
                else:
                    probe.stdin.write(command + "\n")
                    probe.stdin.flush()
                if probe.stdout.readline().strip() != command:
                    raise RuntimeError(f"Dart failed during {command}")
                if command == "server" and probe.wait(timeout=10) != 0:
                    raise RuntimeError("Dart did not shut down cleanly")
            elif command == "rss":
                reply = sp.check_output(["ps", "-o", "rss=", "-p", str(server.pid)],
                                        text=True).strip()
            elif command == "kill":
                stop(server)
                server = None
            elif command == "crash":
                pg("stop", "-m", "immediate")
            elif command == "resume":
                pg("start")
            else:
                raise RuntimeError(f"unexpected driver request {command!r}")
            driver.stdin.write(reply + "\n")
            driver.stdin.flush()
        if driver.wait() != 0:
            raise RuntimeError(f"chaos driver failed (server status {server.poll() if server else None})")
    finally:
        signal.alarm(0)
        stop(probe)
        stop(driver)
        stop(server)
        if (data / "postmaster.pid").exists():
            pg("stop", "-m", "fast")


def interrupted(*_):
    raise RuntimeError("interrupted or timed out")


if __name__ == "__main__":
    os.chdir(ROOT)
    for name in list(os.environ):
        if name.startswith("PG") or name == "DATABASE_URL":
            del os.environ[name]
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    if soft != resource.RLIM_INFINITY and soft < 8192:
        resource.setrlimit(resource.RLIMIT_NOFILE, (8192, hard))
    sp.run(["cargo", "build", "--locked", "--release", "--features",
            "postgres", "--example", "chaos"], check=True)
    sp.run(["dart", "pub", "get", "--enforce-lockfile"], cwd="dart",
           stdout=sp.DEVNULL, check=True)
    binary = Path(os.getenv("CARGO_TARGET_DIR", "target")) / "release/examples/chaos"
    signal.signal(signal.SIGALRM, interrupted)
    signal.signal(signal.SIGTERM, interrupted)
    with tempfile.TemporaryDirectory(prefix="ds-chaos-", dir="/tmp") as temp:
        signal.alarm(120)
        run(Path(temp), binary)
