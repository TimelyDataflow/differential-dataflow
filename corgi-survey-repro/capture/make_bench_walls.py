"""Write `bench_walls.py` from the LDBC harness's `benchmark.py`, in `~/Projects/pr-1120` on mini-00:
the same, with each event's wall-clock start and end (`t0`, `t1`, unix ns) in its JSON, so that
`parse-ingest.py` can place ingest calls in phases. Run from that directory."""
s = open("benchmark.py").read()
old = "            metrics, replies = server.commands(commands)\n            event.update(metrics)\n"
assert s.count(old) == 1
new = "            t0 = time.time_ns()\n            metrics, replies = server.commands(commands)\n            event.update(metrics, t0=t0, t1=time.time_ns())\n"
s = s.replace(old, new).replace("import argparse\n", "import argparse\nimport time\n", 1)
open("bench_walls.py", "w").write(s)
