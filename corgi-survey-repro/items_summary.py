"""Item merge against the positions merge (`items` binary) and the plain linear merge (rank-merge,
unmodified), ns per input row, per shape, per round.

python3 items_summary.py results/items-r1.tsv results/rank-merge-items-r1.tsv results/rank-merge-random-items-r1.tsv [r2 ...]

Each `items` file ends with its totals (sums of each call's least of its runs); the linear
times are each pair's least `linear` total over its runs, summed over the shape."""
import sys
from collections import defaultdict

args = sys.argv[1:]
rounds = [args[i:i + 3] for i in range(0, len(args), 3)]
SHAPES = ("captured", "long", "deep", "random")
print("round\tshape\trows\tpositions\titems\tdescent\tconversion\twrite\titems_readout\tpositions_readout\tlinear")
for k, (items, rm, rmr) in enumerate(rounds, 1):
    tot = {}
    seen = False
    for line in open(items):
        f = line.rstrip("\n").split("\t")
        if f[0] == "shape":
            seen = True
            continue
        if seen and f[0] in SHAPES:
            rows = int(f[1])
            pos, pos_ro, it, de, co, wr, it_ro = map(float, f[2:9])
            tot[f[0]] = dict(rows=rows, positions=pos, items=it, descent=de, conversion=co, write=wr, items_readout=it_ro, positions_readout=pos_ro)
    # Linear: least total per pair, summed per shape.
    least = defaultdict(lambda: float("inf"))
    rows = {}
    for line in open(rm):
        f = line.rstrip("\n").split("\t")
        if len(f) < 6 or f[1] != "linear" or f[4] != "total":
            continue
        least[f[0]] = min(least[f[0]], int(f[5]))
        rows[f[0]] = int(f[3])
    for line in open(rmr):
        f = line.rstrip("\n").split("\t")
        if len(f) < 6 or f[0] != "random" or f[2] != "linear" or f[4] != "total":
            continue
        least["random"] = min(least["random"], int(f[5]))
        rows["random"] = int(f[1])
    lin = defaultdict(float)
    lrows = defaultdict(int)
    for pair, ns in least.items():
        shape = pair if pair in ("long", "deep", "random") else "captured"
        lin[shape] += ns
        lrows[shape] += rows[pair]
    for s in SHAPES:
        t = tot[s]
        assert lrows[s] == t["rows"], (s, lrows[s], t["rows"])
        print(f"{k}\t{s}\t{t['rows']}\t{t['positions']:.2f}\t{t['items']:.2f}\t{t['descent']:.2f}\t{t['conversion']:.2f}\t{t['write']:.2f}\t{t['items_readout']:.2f}\t{t['positions_readout']:.2f}\t{lin[s] / lrows[s]:.2f}")
