"""Check the capture run against the timing run by call signature, and write the repro's manifest."""
import re, sys, os
sys.path.insert(0, '.')
from survey_calls import calls
c6 = calls("sf1-bench/cap9018d09e-c6.log")
sel = {}
for l in open("capture-sig-selection.tsv"):
    *sig, which = l.rstrip("\n").split("\t"); sel["\t".join(sig)] = which
seen, found = {}, {}
for r in c6:
    k = (r[1], r[2], r[3]); sig = f"{r[1]}\t{r[2]}\t{r[3]}\t{seen.get(k, 0)}"; seen[k] = seen.get(k, 0) + 1
    if sig in sel: found[r[0]] = (r, sel[sig])
data = sys.argv[1]
files = {int(f[5:10]) for f in os.listdir(data) if f.startswith("pair-")}
print("signatures", len(sel), "found in capture run", len(found), "files written for", len(files), "calls; same set:", files == set(found))
tot = sum(r[5] for r in c6); kept = sum(v[0][5] for v in found.values())
top = sum(v[0][5] for v in found.values() if v[1] == "top")
print("capture run: calls %d, survey ms %.1f; kept %.1f ms, share %.3f (top 100: %.3f, sample 50: %.3f)" % (len(c6), tot / 1e6, kept / 1e6, kept / tot, top / tot, (kept - top) / tot))
spines = {}
for l in open("sf1-bench/cap9018d09e-c6.log"):
    m = re.match(r"^SPINE (\w+)@(\[.*\]) install=(.*)$", l.rstrip())
    if m: spines[m[2]] = (m[1], m[3])
with open(os.path.join(data, "manifest.tsv"), "w") as f:
    f.write("idx\tselection\tlabel\toperator\tprogram\trows_a\trows_b\tldbc_view_ns\tldbc_survey_ns\n")
    for i in sorted(found):
        r, which = found[i]; op, prog = spines.get(r[1].split("@", 1)[1], ("?", "?"))
        f.write(f"{i}\t{which}\t{r[1]}\t{op}\t{prog}\t{r[2]}\t{r[3]}\t{r[4]}\t{r[5]}\n")
