"""Choose pairs from the timing run: the 100 largest survey times and a seeded sample of 50 others,
written as call signatures `(label, rows_a, rows_b, occurrence)`."""
import random, sys
sys.path.insert(0, '.')
from survey_calls import calls
c3 = calls("sf1-bench/cap9018d09e-c3.log")
seen, sig = {}, {}
for r in c3:
    k = (r[1], r[2], r[3]); sig[r[0]] = f"{r[1]}\t{r[2]}\t{r[3]}\t{seen.get(k, 0)}"; seen[k] = seen.get(k, 0) + 1
s = sorted(c3, key=lambda r: -r[5])
top = [r[0] for r in s[:100]]
random.seed(0); sample = [r[0] for r in random.sample(s[100:], 50)]
with open("capture-sig.txt", "w") as f:
    for i in top: f.write(sig[i] + "\n")
    for i in sample: f.write(sig[i] + "\n")
with open("capture-sig-selection.tsv", "w") as f:
    for i in top: f.write(f"{sig[i]}\ttop\n")
    for i in sample: f.write(f"{sig[i]}\tsample\n")
print(len(top) + len(sample), "signatures,", len(set(sig[i] for i in top + sample)), "distinct")
