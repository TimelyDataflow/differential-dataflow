"""Totals for the positions merge against the rank-merge arms, from interleaved runs.

`python3 positions_summary.py results/positions-r1.tsv results/positions-r2.tsv -- results/rank-merge-pos-r1.tsv results/rank-merge-pos-r2.tsv`

For each shape (the 150 captured pairs, `long`, `deep`): per pair the least complete-call time over
every run, summed over the shape's pairs and divided by its input rows (both sides): the positions
merge (rows gathered by position), the same with consecutive positions copied as runs, the
positions merge's readout alone, and each rank-merge algorithm (`linear`, `early`, `late`,
`emission`, the last being 9018d09e's survey plus emission).
"""
import collections, sys

args = sys.argv[1:]
cut = args.index('--')
mine, theirs = args[:cut], args[cut + 1:]
shape = lambda name: 'captured' if name.isdigit() else name
rows, pos = {}, collections.defaultdict(lambda: [[], [], []])
for path in mine:
    for line in open(path):
        f = line.rstrip('\n').split('\t')
        if len(f) != 6 or f[0] == 'name': continue
        rows[f[0]] = int(f[1]) + int(f[2])
        for k in range(3): pos[f[0]][k].append(float(f[3 + k]))
rank = collections.defaultdict(list)
for path in theirs:
    for line in open(path):
        f = line.rstrip('\n').split('\t')
        if len(f) >= 6 and f[4] == 'total': rank[(f[0], f[1])].append(int(f[5]) / 1e6)
for sh in ('captured', 'long', 'deep'):
    names = [n for n in rows if shape(n) == sh]
    total = sum(rows[n] for n in names)
    ns = lambda ms: ms * 1e6 / total
    p = [sum(min(pos[n][k]) for n in names) for k in range(3)]
    print(f"== {sh}: {len(names)} pairs, {total} input rows (least per pair over every run)")
    print(f"  positions                    {ns(p[0]):6.2f} ns/row")
    print(f"  positions, with block copy   {ns(p[1]):6.2f} ns/row")
    print(f"  positions' readout           {ns(p[2]):6.2f} ns/row ({100 * p[2] / p[0]:.0f}% of positions)")
    for algo in ('linear', 'early', 'late', 'emission'):
        xs = [rank[(n, algo)] for n in names]
        if all(xs): print(f"  rank-merge {algo:9}         {ns(sum(min(x) for x in xs)):6.2f} ns/row")
