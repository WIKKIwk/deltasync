"""Verify all measured rounds and render the benchmark tables from the CI artifact."""
import gzip
import json
import math
from pathlib import Path
import sys


ENGINES = {"delta": "DeltaSync", "electric": "ElectricSQL", "supabase": "Supabase Realtime"}


def rank(values, p):
    return sorted(values)[math.ceil(len(values) * p / 100) - 1] / 1000


def check(run):
    assert run["verified_rows"] == 100000 and len(run["rounds"]) == 30
    for rev, record in enumerate(run["rounds"], 2):
        assert rev == record["revision"]
        assert record["change"] == {0: "batch", 5: "move"}.get(rev % 6, "status")
        values = record["receipt_us"]
        assert len(values) == 2000 and 0 < min(values) and sorted(values) == values
        assert record["json_bytes"] > 0 and record["write_us"] > 0
    for group in ["server", "database"]:
        sample = run[group]
        assert sample["cpu_us"] > 0 and sample["seconds"] >= 15
        assert len(sample["memory_bytes"]) == 32 and min(sample["memory_bytes"]) > 0
    assert run["statement_calls"] >= 30 and run["statement_rows"] >= 505


def table(runs):
    def row(*values):
        print("| " + " | ".join(map(str, values)) + " |")

    row("Delivery", "Rounds", "p50, ms", "p95, ms", "p99, ms", "Max, ms", "Data JSON, MiB")
    row("---", *["---:"] * 6)
    for key, title in ENGINES.items():
        records = runs[key]["rounds"]
        times = [v for r in records for v in r["receipt_us"]]
        size = sum(r["json_bytes"] for r in records)
        row(title, len(records), *(f"{rank(times, p):,.3f}" for p in [50, 95, 99, 100]), f"{size / 2**20:,.2f}")

    print()
    row("Change", "Engine", "p50, ms", "p95, ms", "Last client p95, ms", "Mean JSON B/client")
    row("---", "---", *["---:"] * 4)
    for name in ["status", "move", "batch"]:
        for key, title in ENGINES.items():
            records = [r for r in runs[key]["rounds"] if r["change"] == name]
            times = [v for r in records for v in r["receipt_us"]]
            size = sum(r["json_bytes"] for r in records)
            last = [r["receipt_us"][-1] for r in records]
            row(name, title, f"{rank(times, 50):,.3f}", f"{rank(times, 95):,.3f}",
                f"{rank(last, 95):,.3f}", f"{size / len(times):,.1f}")

    print()
    row("Engine", "Wall, s", "Server CPU, %", "Server MiB", "PG CPU, %", "PG MiB",
        "SQL calls", "SQL rows", "Write p95, ms")
    row("---", *["---:"] * 8)
    for key, title in ENGINES.items():
        run = runs[key]
        resources = []
        for group in ["server", "database"]:
            data = run[group]
            resources.extend([f"{data['cpu_us'] / data['seconds'] / 10000:,.2f}",
                              f"{max(data['memory_bytes']) / 2**20:,.1f}"])
        writes = [r["write_us"] for r in run["rounds"]]
        row(title, f"{run['server']['seconds']:.2f}", *resources,
            f"{run['statement_calls']:,}", f"{run['statement_rows']:,}", f"{rank(writes,95):,.3f}")


if __name__ == "__main__":
    source = Path(sys.argv[1])
    if source.is_dir():
        runs = {k: json.loads((source / (k + ".json")).read_text()) for k in ENGINES}
    else:
        runs = json.loads(gzip.decompress(source.read_bytes()))
    for name in ENGINES:
        assert runs[name]["engine"] == name
        check(runs[name])
    if len(sys.argv) == 3:
        raw = json.dumps(runs, separators=(",", ":")).encode()
        Path(sys.argv[2]).write_bytes(gzip.compress(raw, mtime=0))
    table(runs)
