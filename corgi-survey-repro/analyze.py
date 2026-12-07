"""Summaries of a survey result file (`results/survey-n5.tsv`): per program, and the pairs with the largest gaps."""
import sys, collections
lines = open(sys.argv[1]).read().splitlines()
head = lines[1].split("\t")
rows = [dict(zip(head, l.split("\t"))) for l in lines[2:] if l and l[0].isdigit()]
F = lambda r, k: float(r[k])
print("pairs", len(rows))
for sel in ("top", "sample"):
    rs = [r for r in rows if r["selection"] == sel]
    print(sel, len(rs), "ref_kv %.1f flat_kv %.1f ref_rows %.1f flat_rows %.1f ldbc %.1f" % tuple(sum(F(r, k) for r in rs) for k in ("ref_kv_ms", "flat_kv_ms", "ref_rows_ms", "flat_rows_ms", "ldbc_survey_ms")))
by = collections.defaultdict(lambda: [0, 0, 0, 0, 0, 0])
for r in rows:
    b = by[(r["program"], r["label"])]; b[0] += 1
    for i, k in enumerate(("ref_kv_ms", "flat_kv_ms", "ref_rows_ms", "flat_rows_ms", "ldbc_survey_ms"), 1): b[i] += F(r, k)
print("by arrangement (pairs, ref_kv, flat_kv, ref_rows, flat_rows, ldbc), largest flat_rows first:")
for k, v in sorted(by.items(), key=lambda x: -x[1][4])[:10]:
    print("  %-6s %-22s %3d  %8.1f %8.1f %8.1f %8.1f %8.1f" % (k[0], k[1], v[0], *v[1:]))
def show(title, key, n=8):
    print(title)
    for r in sorted(rows, key=key, reverse=True)[:n]:
        print("  idx %s %s %s rows %s+%s  ref_kv %s flat_kv %s ref_rows %s flat_rows %s  runs_kv %s runs_rows %s shared %s sizes %s shared_rows %s lanes %s key %s val %s" % (
            r["idx"], r["program"], r["label"], r["rows_a"], r["rows_b"], r["ref_kv_ms"], r["flat_kv_ms"], r["ref_rows_ms"], r["flat_rows_ms"],
            r["runs_kv"], r["runs_rows"], r["shared_kv_groups"], r[[h for h in head if h.startswith("shared_sizes")][0]], r["shared_rows_groups"], r["distinct_per_time_lane"], r["key_shape"], r["val_shape"]))
show("largest flat - reference over (key, val), ms:", lambda r: F(r, "flat_kv_ms") - F(r, "ref_kv_ms"))
show("largest flat - reference over whole rows, ms:", lambda r: F(r, "flat_rows_ms") - F(r, "ref_rows_ms"))
show("largest flat whole rows - reference (key, val), ms:", lambda r: F(r, "flat_rows_ms") - F(r, "ref_kv_ms"))
show("largest ratio flat/reference over (key, val), pairs over 1 ms:", lambda r: F(r, "flat_kv_ms") / F(r, "ref_kv_ms") if F(r, "ref_kv_ms") > 1 else 0)
