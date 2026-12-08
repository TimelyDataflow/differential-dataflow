"""Positions merge arms, LDBC mixed: wire and initial tick per run, and answers matched across runs.
`python3 summarize-mp.py <new arm> ...` (arms in the order to print)."""
import json, sys
from pathlib import Path
R = Path(__file__).resolve().parent
TAGS = sys.argv[1].split(",")
arms = sys.argv[2:]
for scale in ("sf01", "sf1"):
    d = R / f"{scale}-bench"
    expected, means = None, {}
    print(f"== {scale} mixed (measured wire ms; initial tick ms)")
    for arm in arms:
        ws, ts = [], []
        for tag in TAGS:
            ev = json.loads((d / f"{arm}-{tag}.json").read_text())["events"]
            ans = [(e["round"], e["state"], e["phase"], e["rows"], e["answer_sha256"]) for e in ev if "answer_sha256" in e]
            if expected is None: expected = ans
            assert ans == expected, (scale, arm, tag)
            ws.append(sum(e["wire_ms"] for e in ev if not e["warmup"]))
            ts.append(sum(e["wire_ms"] for e in ev if e["phase"].startswith("initial_tick")))
        means[arm] = (sum(ws) / 2, sum(ts) / 2)
        print(f"  {arm:10} wire {ws[0]:9.1f} {ws[1]:9.1f}  tick {ts[0]:8.1f} {ts[1]:8.1f}")
    print(f"  answers matched: {len(expected)} reads x {2 * len(arms)} runs")
    base = means[arms[0]]
    for arm in arms[1:]:
        print(f"  {arms[0]} / {arm}: wire {100 * (base[0] / means[arm][0] - 1):+.1f}%  tick {100 * (base[1] / means[arm][1] - 1):+.1f}%")
