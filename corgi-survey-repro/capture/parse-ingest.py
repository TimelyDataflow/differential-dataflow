"""Ingest step timers by phase: `parse-ingest.py <scale>-bench <arm>-<tag> ...`. Each INGEST line in a
run's server log is placed in the benchmark event whose wall-clock window holds its start (from
bench_walls.py); calls in `initial_tick` events are the initial tick, the others the rest. Prints,
per run and part: calls, rows in, rows a call, rows out, and each step's ms and ns a row in."""
import json, sys, collections, bisect
d = sys.argv[1]
for run in sys.argv[2:]:
    events = json.load(open(f"{d}/{run}.json"))["events"]
    wins = sorted((e["t0"], e["t1"], e["phase"]) for e in events)
    starts = [w[0] for w in wins]
    agg = {s: [0, 0, 0, collections.Counter()] for s in ("initial tick", "rest")}
    for line in open(f"{d}/{run}.log"):
        if not line.startswith("INGEST\t"): continue
        f = line.rstrip("\n").split("\t")
        t, kind, rows, out = int(f[1]), f[2], int(f[3]), int(f[4])
        k = bisect.bisect_right(starts, t) - 1
        phase = wins[k][2] if k >= 0 and t <= wins[k][1] else "-"
        a = agg["initial tick" if phase.startswith("initial_tick") else "rest"]
        a[0] += 1; a[1] += rows; a[2] += out
        for kv in f[5:]:
            name, ns = kv.split("="); a[3][name] += int(ns)
    tick = sum(e["wire_ms"] for e in events if e["phase"].startswith("initial_tick"))
    wire = sum(e["wire_ms"] for e in events if not e["warmup"])
    print(f"== {run}: wire {wire:.1f} ms, initial tick {tick:.1f} ms")
    for part, (calls, rows, out, steps) in agg.items():
        total = sum(steps.values())
        print(f"  {part}: {calls} calls, {rows} rows in ({rows / max(calls, 1):.0f} a call), {out} rows out; ingest {total / 1e6:.1f} ms ({total / max(rows, 1):.2f} ns/row)")
        for name, ns in steps.most_common():
            print(f"    {name:12} {ns / 1e6:9.1f} ms  {ns / max(rows, 1):6.2f} ns/row")
