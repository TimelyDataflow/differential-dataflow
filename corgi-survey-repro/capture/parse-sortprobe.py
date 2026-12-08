"""Sort probe notes by phase: `parse-sortprobe.py <run>.json <run>.log`. Each SORTPROBE line (see
apply_sortprobe.py) is placed in the benchmark event whose wall-clock window holds its time; calls in
`initial_tick` events are the initial tick, the others the rest. Prints, per part: the time in the
sort's set-up, its final pass, the packing attempts that packed and those that did not, and the
sorts after each; the fields that packed and those that did not, weighted by rows still tied; and
each position by outcome (packed with two or more fields that vary, packed with at most one, or
not packed and why); and per row shape, the same, with the bits of each leaf field the packing examined."""
import json, sys, collections, bisect
events = json.load(open(sys.argv[1]))["events"]
wins = sorted((e["t0"], e["t1"], e["phase"]) for e in events)
starts = [w[0] for w in wins]
parts = {p: collections.Counter() for p in ("initial tick", "rest")}
shapes = {p: collections.defaultdict(collections.Counter) for p in parts}
tries = {p: collections.defaultdict(collections.Counter) for p in parts}
whys = {p: collections.defaultdict(collections.Counter) for p in parts}
for line in open(sys.argv[2]):
    if not line.startswith("SORTPROBE\t"): continue
    _, t, rows, shape, notes = line.rstrip("\n").split("\t")
    t, rows = int(t), int(rows)
    k = bisect.bisect_right(starts, t) - 1
    phase = wins[k][2] if k >= 0 and t <= wins[k][1] else "-"
    part = "initial tick" if phase.startswith("initial_tick") else "rest"
    for c in (parts[part], shapes[part][shape]):
        c["calls"] += 1; c["rows"] += rows
    for note in notes.split("|"):
        name, *kv = note.split(" ")
        kv = dict(x.split("=", 1) for x in kv)
        for c in (parts[part], shapes[part][shape]):
            if name in ("setup", "starts"):
                c[name] += int(kv["ns"])
            else:
                ok = int(kv["packed"]) > 1
                tag = "packed" if ok else "unpacked"
                c[f"pack try, {tag}"] += int(kv["pack_ns"])
                c[f"sort, {tag}"] += int(kv["sort_ns"])
                c[f"positions, {tag}"] += 1
                c[f"tied rows, {tag}"] += int(kv["tied"])
                c[f"fields, {tag}"] += int(kv["packed"])
        if name == "field":
            tries[part][shape][(int(kv["i"]), kv["packed"], kv["tried"])] += 1
            bits = [int(x) for x in kv["tried"].split(",") if x != "nonleaf"]
            n = int(kv["packed"])
            if n > 1:
                # Packed: whether more than one of the packed fields varies.
                kind = "packed, two or more varying" if sum(1 for x in bits[:n] if x > 0) > 1 else "packed, at most one varying"
            elif "nonleaf" in kv["tried"].split(",")[:2]:
                kind = "not packed, a non-leaf field"
            elif bits and bits[0] == 64:
                kind = "not packed, first field 64 bits"
            else:
                kind = "not packed, two fields over 64 bits"
            why = whys[part][kind]
            why["positions"] += 1; why["tied"] += int(kv["tied"])
            why["pack"] += int(kv["pack_ns"]); why["sort"] += int(kv["sort_ns"])
for part, c in parts.items():
    r = c["rows"]
    print(f"== {part}: {c['calls']} calls, {r} rows")
    total = sum(v for k, v in c.items() if k in ("setup", "starts") or k.startswith(("pack try", "sort,")))
    print(f"  sort_rows, as the probe sees it: {total / 1e6:.1f} ms ({total / r:.2f} ns/row)")
    for k in ("setup", "pack try, unpacked", "sort, unpacked", "pack try, packed", "sort, packed", "starts"):
        print(f"    {k:22} {c[k] / 1e6:9.1f} ms  {c[k] / r:6.2f} ns/row")
    for tag in ("packed", "unpacked"):
        print(f"  positions {tag}: {c[f'positions, {tag}']}, fields {c[f'fields, {tag}']}, tied rows {c[f'tied rows, {tag}']} ({c[f'tied rows, {tag}'] / r:.2f} a row in)")
    print("  positions by outcome: count, rows tied on entry a row in, packing try and sort after, ns/row in:")
    for kind, w in sorted(whys[part].items()):
        print(f"    {kind:38} {w['positions']:5}  {w['tied'] / r:5.2f}  try {w['pack'] / r:5.2f}  sort {w['sort'] / r:5.2f}")
    print("  by shape, most rows first:")
    for shape, s in sorted(shapes[part].items(), key=lambda kv: -kv[1]["rows"])[:12]:
        t = sum(v for k, v in s.items() if k in ("setup", "starts") or k.startswith(("pack try", "sort,")))
        print(f"    {shape}: {s['calls']} calls, {s['rows']} rows, {t / max(s['rows'], 1):.2f} ns/row, failed tries {s['pack try, unpacked'] / max(s['rows'], 1):.2f} ns/row")
        for (i, p, tr), n in sorted(tries[part][shape].items()):
            print(f"      position {i}: packed {p} field(s); bits examined {tr}; {n} calls")
