"""Summaries of distinct counts, weighted by rows.

`python3 distinct_summary.py results/stats.tsv [results/distinct-all-merges.log]`

From `stats` output (the captured pairs) and, optionally, from a server log of the distinct-count
capture patch (every merge survey of one LDBC SF1 run), print for each leaf column the
distribution over pairs of distinct values per row (distinct over both sides ÷ rows on both
sides), weighted by rows: median, p90 and max; the bits of max − min; and the mean run length of
equal adjacent values (rows ÷ runs, both sides). Then the same by arrangement, and, for the
captured pairs, the same for whole keys, whole values and `(key, val)` pairs.
"""
import collections, re, sys

def wq(pairs, q):
    """The weighted quantile `q` of `(value, weight)` pairs."""
    pairs = sorted(pairs)
    total = sum(w for _, w in pairs)
    if total == 0: return float('nan')
    acc = 0
    for v, w in pairs:
        acc += w
        if acc >= q * total: return v
    return pairs[-1][0]

def leaf_rows(records):
    """records: dicts with leaf, label, program, rows_a, rows_b, distinct_both, bits, runs_a, runs_b."""
    by = collections.defaultdict(list)
    for r in records:
        rows = r['rows_a'] + r['rows_b']
        if rows == 0: continue
        by[r['leaf']].append((r['distinct_both'] / rows, rows, r['bits'], rows / max(1, r['runs_a'] + r['runs_b']), r))
    return by

def show(title, by, order=None):
    print(title)
    print(f"  {'leaf':14} {'calls':>6} {'rows':>12}  {'distinct/row: median':>21} {'p90':>8} {'max':>8}  {'bits: median':>13} {'max':>4}  {'mean run: median':>17} {'min':>8}")
    for leaf in order or sorted(by):
        xs = by[leaf]
        ratio = [(x[0], x[1]) for x in xs]
        bits = [(x[2], x[1]) for x in xs]
        run = [(x[3], x[1]) for x in xs]
        print(f"  {leaf:14} {len(xs):6d} {sum(x[1] for x in xs):12d}  {wq(ratio, .5):21.4f} {wq(ratio, .9):8.4f} {max(r[0] for r in ratio):8.4f}  {wq(bits, .5):13d} {max(b[0] for b in bits):4d}  {wq(run, .5):17.2f} {min(r[0] for r in run):8.2f}")

def by_arrangement(title, records, top):
    rows = collections.Counter()
    for r in records:
        if r['leaf'].startswith('time.0'): rows[(r['program'], r['label'])] += r['rows_a'] + r['rows_b']
    print(title)
    for (prog, label), n in rows.most_common(top):
        sub = [r for r in records if (r['program'], r['label']) == (prog, label)]
        show(f" {prog} {label}: {n} rows", leaf_rows(sub))

def ints(r, keys):
    for k in keys: r[k] = int(r[k])
    return r

def main():
    stats = sys.argv[1]
    leaves, pairs = [], []
    for line in open(stats):
        f = line.rstrip('\n').split('\t')
        if f[0] == 'LEAF':
            r = dict(zip(['idx', 'program', 'label', 'selection', 'leaf', 'rows_a', 'rows_b', 'distinct_a', 'distinct_b', 'distinct_both', 'min', 'max', 'bits', 'runs_a', 'runs_b'], f[1:]))
            leaves.append(ints(r, ['rows_a', 'rows_b', 'distinct_a', 'distinct_b', 'distinct_both', 'bits', 'runs_a', 'runs_b']))
        elif f[0] == 'PAIR':
            r = dict(zip(['idx', 'program', 'label', 'selection', 'rows_a', 'rows_b', 'keys_a', 'keys_b', 'keys_both', 'vals_a', 'vals_b', 'vals_both', 'kv_a', 'kv_b', 'kv_both', 'key_shape', 'val_shape'], f[1:]))
            pairs.append(ints(r, ['rows_a', 'rows_b', 'keys_a', 'keys_b', 'keys_both', 'vals_a', 'vals_b', 'vals_both', 'kv_a', 'kv_b', 'kv_both']))
    print(f"captured pairs: {len(pairs)}, rows {sum(p['rows_a'] + p['rows_b'] for p in pairs)}")
    show("captured pairs, per leaf column, weighted by rows:", leaf_rows(leaves))
    print("captured pairs, whole columns, distinct over both sides per row, weighted by rows:")
    for what in ('keys', 'vals', 'kv'):
        ratio = [(p[what + '_both'] / (p['rows_a'] + p['rows_b']), p['rows_a'] + p['rows_b']) for p in pairs]
        side = [(p[what + '_a'] / p['rows_a'], p['rows_a']) for p in pairs] + [(p[what + '_b'] / p['rows_b'], p['rows_b']) for p in pairs if p['rows_b']]
        print(f"  {what:5} both sides: median {wq(ratio, .5):.4f} p90 {wq(ratio, .9):.4f} max {max(r[0] for r in ratio):.4f};  one side: median {wq(side, .5):.4f} p90 {wq(side, .9):.4f} max {max(r[0] for r in side):.4f}")
    by_arrangement("captured pairs, by arrangement (the 6 with the most rows):", leaves, 6)
    if len(sys.argv) > 2:
        spines, recs = {}, []
        for line in open(sys.argv[2]):
            m = re.match(r"^SPINE (\w+)@(\[.*\]) install=(.*)$", line.rstrip())
            if m: spines[m[2]] = m[3]
            f = line.rstrip('\n').split('\t')
            if f[0] == 'DISTINCT':
                r = dict(zip(['idx', 'label', 'leaf', 'rows_a', 'rows_b', 'distinct_a', 'distinct_b', 'distinct_both', 'min', 'max', 'bits', 'runs_a', 'runs_b'], f[1:]))
                recs.append(ints(r, ['rows_a', 'rows_b', 'distinct_a', 'distinct_b', 'distinct_both', 'bits', 'runs_a', 'runs_b']))
        for r in recs: r['program'] = spines.get(r['label'].split('@', 1)[-1], '?')
        calls = len({r['idx'] for r in recs})
        rows = sum(r['rows_a'] + r['rows_b'] for r in recs if r['leaf'] == 'time.0')
        print(f"\nall merge surveys of one LDBC SF1 run: {calls} calls, {rows} rows")
        show("all merges, per leaf column, weighted by rows:", leaf_rows(recs))
        by_arrangement("all merges, by arrangement (the 6 with the most rows):", recs, 6)

main()
