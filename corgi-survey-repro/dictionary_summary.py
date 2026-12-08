"""Totals for the dictionary prototype against the rank-merge arms, from interleaved runs.

`python3 dictionary_summary.py results/dictionary-r1.tsv results/dictionary-r2.tsv -- results/rank-merge-r1.tsv results/rank-merge-r2.tsv`

For each shape (the 150 captured pairs, `long`, `deep`), per pair the least time over every run,
summed over the shape's pairs and divided by its input rows (both sides): the dictionary merge
(merge steps only, from encoded inputs to encoded outputs), its encoding, and each rank-merge
algorithm's complete call (`linear`, `early`, `late`, `emission`). The rank-merge prototype reports
the median of its runs; the medians are given too.
"""
import collections, statistics, sys

args = sys.argv[1:]
cut = args.index('--')
mine, theirs = args[:cut], args[cut + 1:]
STEPS = ["encode_key", "encode_val", "encode_time", "dict_key", "dict_val", "dict_time", "remap", "pack", "merge", "emit"]

shape = lambda name: 'captured' if name.isdigit() else name
rows = {}
dict_total = collections.defaultdict(list)
dict_steps = collections.defaultdict(lambda: collections.defaultdict(list))
distinct = {}
for path in mine:
    head = None
    for line in open(path):
        f = line.rstrip('\n').split('\t')
        if f[0] == 'name': head = f; continue
        if head is None or len(f) != len(head): continue
        r = dict(zip(head, f))
        n = r['name']
        rows[n] = int(r['rows_a']) + int(r['rows_b'])
        dict_total[n].append(float(r['merge_total_ms']))
        for s in STEPS: dict_steps[n][s].append(float(r[s + '_ms']))
        distinct[n] = (int(r['distinct_key']), int(r['distinct_val']), int(r['distinct_time']), int(r['id_bits']), int(r['packed']))

rank = collections.defaultdict(list)
for path in theirs:
    for line in open(path):
        f = line.rstrip('\n').split('\t')
        if len(f) < 6 or f[4] != 'total': continue
        rank[(f[0], f[1])].append(int(f[5]) / 1e6)

for sh in ('captured', 'long', 'deep'):
    names = [n for n in rows if shape(n) == sh]
    total_rows = sum(rows[n] for n in names)
    print(f"== {sh}: {len(names)} pairs, {total_rows} input rows")
    best = lambda xs: min(xs)
    d = sum(best(dict_total[n]) for n in names)
    e = sum(best(dict_steps[n][s]) for n in names for s in STEPS[:3])
    print(f"  dictionary merge (encoded to encoded)  {d:10.1f} ms  {d * 1e6 / total_rows:6.2f} ns/row (least over {len(dict_total[names[0]])} runs, each the least of its own repeats)")
    print(f"  dictionary encoding (both sides)       {e:10.1f} ms  {e * 1e6 / total_rows:6.2f} ns/row")
    print(f"  dictionary encoding + merge            {d + e:10.1f} ms  {(d + e) * 1e6 / total_rows:6.2f} ns/row")
    for algo in ('linear', 'early', 'late', 'emission'):
        xs = [rank[(n, algo)] for n in names]
        if not all(xs): continue
        b = sum(min(x) for x in xs)
        m = sum(statistics.median(x) for x in xs)
        print(f"  rank-merge {algo:9}                  {b:10.1f} ms  {b * 1e6 / total_rows:6.2f} ns/row (least of {len(xs[0])}); median {m * 1e6 / total_rows:6.2f} ns/row")
    print("  dictionary steps, least per pair, summed:")
    dk = sum(distinct[n][0] for n in names); dv = sum(distinct[n][1] for n in names); dt = sum(distinct[n][2] for n in names)
    for i, s in enumerate(STEPS):
        t = sum(best(dict_steps[n][s]) for n in names)
        per = {0: dk, 3: dk, 1: dv, 4: dv, 2: dt, 5: dt}.get(i, dk + dv + dt)
        print(f"    {s:12} {t:9.2f} ms  {t * 1e6 / total_rows:6.2f} ns/input row  {t * 1e6 / max(per, 1):10.2f} ns/distinct value")
    packed = [n for n in names if distinct[n][4] == 1]
    print(f"  distinct values over both sides' dictionaries: key {dk}, val {dv}, time {dt}; ID bits: max {max(distinct[n][3] for n in names)}")
    print(f"  triples packed into one u64: {len(packed)} of {len(names)} pairs, {sum(rows[n] for n in packed)} of {total_rows} rows")
