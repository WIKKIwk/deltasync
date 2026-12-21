"""Collect server and database cgroup counters outside the client container."""
import json
import os
from pathlib import Path
import subprocess
import sys
import time


class Container:
    def __init__(self, name):
        pid = subprocess.check_output(["docker", "inspect", "-f", "{{.State.Pid}}", name], text=True).strip()
        group = Path(f"/proc/{pid}/cgroup").read_text().strip().split("::")[1]
        self.dir = Path("/sys/fs/cgroup") / group.lstrip("/")

    def sample(self):
        us = int((self.dir / "cpu.stat").read_text().splitlines()[0].split()[1])
        memory = int((self.dir / "memory.current").read_text())
        return time.monotonic(), us, memory


kind, service, db = sys.argv[1:4]
containers = {"server": Container(service), "database": Container(db)}
report = {"engine": kind, "rounds": []}
cmd = ["docker", "run", "--rm", "--network", f"container:{db}",
       "--ulimit", "nofile=65536:65536", "-e", "URL", "-e", "JWT_SECRET",
       "-v", f"{os.environ['RUNNER_TEMP']}/driver:/driver:ro", "ubuntu:24.04", "/driver", kind]
with subprocess.Popen(cmd, stdout=subprocess.PIPE, text=True) as process:
    for line in process.stdout:
        parts = line.split()
        if parts[0] == "BEGIN_MEASURE":
            readings = {k: [c.sample()] for k, c in containers.items()}
        elif parts[0] == "ROUND":
            times = list(map(int, line.split("[")[1].split("]")[0].split()))
            assert len(times) == 2000 and min(times) > 0
            report["rounds"].append(dict(revision=int(parts[1]), change=parts[2],
                                         write_us=int(parts[3]), json_bytes=int(parts[4]), receipt_us=times))
            for k, c in containers.items():
                readings[k].append(c.sample())
        elif parts[0] == "END_MEASURE":
            for k, c in containers.items():
                readings[k].append(c.sample())
                t0, start, _ = readings[k][0]
                t1, end, _ = readings[k][-1]
                report[k] = dict(seconds=t1-t0, cpu_us=end-start,
                                 memory_bytes=[r[2] for r in readings[k]])
        elif parts[0] == "SQL":
            report["statement_calls"] = int(parts[1])
            report["statement_rows"] = int(parts[2])
        elif parts[0] == "VERIFIED":
            report["verified_rows"] = int(parts[1])
    if process.wait():
        sys.exit("driver failed")
assert report["verified_rows"] == 100000 and len(report["rounds"]) == 30
Path(os.environ["RUNNER_TEMP"], "results", kind + ".json").write_text(json.dumps(report))
