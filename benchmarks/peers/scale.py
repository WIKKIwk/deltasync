"""Validate the 27 CI results, archive raw observations and derive public data."""
import argparse
import csv
import gzip
import json
from pathlib import Path
from statistics import median

from report import ENGINES, rank

LOADS = (100, 1000, 2000)
CHANGES = ("status", "move", "batch")


def verify(d, trial, n, engine):
    if (d["trial"], d["clients"], d["engine"]) != (trial, n, engine):
        raise ValueError("Unexpected trial identity")
    if d["verified_rows"] != 100000 or len(d["rounds"]) != 30 or d["join_us"] <= 0:
        raise ValueError("Incomplete run")
    for rev, r in enumerate(d["rounds"], 2):
        times = r["receipt_us"]
        if r["revision"] != rev or r["change"] != {0: "batch", 5: "move"}.get(rev % 6, "status"):
            raise ValueError("Unexpected workload")
        if len(times) != n or min(times) <= 0 or times != sorted(times):
            raise ValueError("Invalid receipt times")
        if r["json_bytes"] <= 0 or r["write_us"] <= 0:
            raise ValueError("Missing volume or SQL timing")
    for group in ["server", "driver", "database"]:
        c = d[group]
        if c["cpu_us"] <= 0 or c["seconds"] < 15 or len(c["memory_bytes"]) != 32 or min(c["memory_bytes"]) <= 0:
            raise ValueError("Missing container samples")
    if d["statement_calls"] < 30 or d["statement_rows"] < 505:
        raise ValueError("Incomplete SQL counters")


def summarize(d):
    rounds = d["rounds"]
    result = {}
    for change in (*CHANGES, "mix"):
        block = [r for r in rounds if change == "mix" or r["change"] == change]
        times = [x for r in block for x in r["receipt_us"]]
        m = {f"p{p}": rank(times, p) for p in [50, 95, 99, 100]}
        m["last"] = rank([r["receipt_us"][-1] for r in block], 95)
        m["bytes"] = sum(r["json_bytes"] for r in block) / len(times)
        result[change] = m
    resources = dict(seconds=d["server"]["seconds"], join=d["join_us"]/1000,
                     sql=d["statement_calls"], rows=d["statement_rows"],
                     write=rank([r["write_us"] for r in rounds], 95),
                     mib=sum(r["json_bytes"] for r in rounds)/2**20)
    for name in ["server", "database", "driver"]:
        c = d[name]
        resources[name + "_cpu"] = c["cpu_us"]/c["seconds"]/10000
        resources[name + "_mem"] = max(c["memory_bytes"])/2**20
        resources[name + "_seconds"] = c["cpu_us"]/1e6
    result["run"] = resources
    return result


def build(raw):
    data = {}
    for n in LOADS:
        data[n] = {}
        for engine in ENGINES:
            series = []
            for trial in (1, 2, 3):
                d = raw[f"{trial}-{n}-{engine}"]
                verify(d, trial, n, engine)
                series.append(summarize(d))
            data[n][engine] = {group: {key: [s[group][key] for s in series] for key in metrics}
                               for group, metrics in series[0].items()}
    if len(raw) != 27 or len({(d["run"], d["commit"]) for d in raw.values()}) != 1:
        raise ValueError("Require one complete matrix from one commit")
    return data


def publish(data, out):
    out.mkdir(exist_ok=True)
    (out/"data.json").write_text(json.dumps(data, indent=2)+"\n")
    with (out/"trials.csv").open("w", newline="") as f:
        table = csv.writer(f, lineterminator="\n")
        table.writerow(["clients", "engine", "scope", "metric", "trial_1", "trial_2", "trial_3", "median"])
        for n, engines in data.items():
            for engine, groups in engines.items():
                for scope, metrics in groups.items():
                    for key, vals in metrics.items():
                        table.writerow([n, engine, scope, key, *vals, median(vals)])


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("source", type=Path, help="downloaded workflow artifacts or the published gzip file")
    parser.add_argument("output", type=Path)
    parser.add_argument("--archive", type=Path)
    args = parser.parse_args()
    if args.source.is_dir():
        raw = {}
        for path in args.source.rglob("*.json"):
            if path.stem in raw:
                raise ValueError("Duplicate file")
            raw[path.stem] = json.loads(path.read_text())
    else:
        raw = json.loads(gzip.decompress(args.source.read_bytes()))
    publish(build(raw), args.output)
    if args.archive:
        args.archive.write_bytes(gzip.compress(json.dumps(raw, sort_keys=True, separators=(",", ":")).encode(), mtime=0))
