"""Run only against a private, disposable Unix-socket PostgreSQL cluster."""
import argparse
import os
from pathlib import Path
import resource
import signal
import sys
import subprocess as sp
import tempfile

ROOT = Path(__file__).resolve().parents[2]


def stop(process):
    if process is not None and process.poll() is None:
        process.kill()
        process.wait(timeout=10)


def profile(pid, output, label):
    # Only inspect our disposable child. Never request allocation contents.
    with (output / f"{label}.heap").open("w") as f:
        sp.run(["heap", "--noContent", "--showSizes", "-s", str(pid)],
               check=True, stdout=f, timeout=15)
    if label == "cold":
        with (output / "cold.stacks").open("w") as f:
            sp.run(["malloc_history", str(pid), "-allBySize", "-fullStacks"], stdout=f, check=True, timeout=15)


def time_wait(lines, port):
    # Count only this disposable listener. Server-side entries share its
    # port and must not be added to the ephemeral client port count.
    clients, server = 0, 0
    for line in lines:
        cols = line.split()
        if len(cols) < 6 or cols[5] != "TIME_WAIT":
            continue
        local, remote = (addr.replace(":", ".") for addr in cols[3:5])
        if not all(addr.startswith("127.0.0.1.") for addr in (local, remote)):
            continue
        clients += remote == f"127.0.0.1.{port}"
        server += local == f"127.0.0.1.{port}"
    return clients, server


def run(directory, binary, profile_dir=None, max_server_mib=None, tcp_stats=False):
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
                env = os.environ.copy()
                if profile_dir and port != "0":
                    env["MallocStackLogging"] = "1"
                    env["MallocStackLoggingDirectory"] = str(directory)
                server = sp.Popen([binary, "serve", directory, port], env=env,
                                  stdout=sp.PIPE, text=True)
                port = str(int(server.stdout.readline()))
                reply = port
            elif command in ("cache", "database", "server"):
                if profile_dir and command in ("cache", "server"):
                    profile(server.pid, profile_dir, "warm" if command == "cache" else "cold")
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
                if max_server_mib is not None and int(reply) > max_server_mib * 1024:
                    raise RuntimeError(f"server RSS {reply} KiB exceeds {max_server_mib} MiB")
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
        if tcp_stats:
            flags = ["-ant"] if sys.platform.startswith("linux") else ["-an", "-p", "tcp"]
            lines = sp.check_output(["netstat", *flags], text=True, timeout=5).splitlines()
            clients, listener = time_wait(lines, port)
            print(f"TIME_WAIT client={clients} server={listener}", flush=True)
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
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile-dir", type=Path, help="new directory for macOS heap and stack reports")
    parser.add_argument("--max-server-mib", type=int, help="fail on a sampled server RSS above this limit")
    parser.add_argument("--tcp-stats", action="store_true",
                        help="report loopback TIME_WAIT counts after each round (requires netstat)")
    parser.add_argument("--repeat", type=int, default=1,
                        help="consecutive isolated rounds, with one build")
    args = parser.parse_args()
    if args.repeat < 1:
        parser.error("--repeat must be positive")
    if args.max_server_mib is not None and args.max_server_mib <= 0:
        parser.error("--max-server-mib must be positive")
    profile_dir = args.profile_dir
    if profile_dir:
        profile_dir = profile_dir.absolute()
        profile_dir.mkdir(mode=0o700)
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
    for index in range(1, args.repeat + 1):
        output = profile_dir
        if args.repeat > 1:
            print(f"round={index}/{args.repeat}", flush=True)
            if output:
                output = output / f"round-{index}"
                output.mkdir(mode=0o700)
        with tempfile.TemporaryDirectory(prefix="ds-chaos-", dir="/tmp") as temp:
            signal.alarm(120)
            run(Path(temp), binary, output, args.max_server_mib, args.tcp_stats)
