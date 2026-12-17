"""Compare private tactic variants in a disposable copy with release-sized passes."""
import csv
import os
from pathlib import Path
import shutil
import statistics
import subprocess
import sys
import tempfile


def edit(path, old, new):
    text = path.read_text()
    if text.count(old) != 1:
        raise ValueError(f"Expected exactly one occurrence of {old!r} in {path}")
    path.write_text(text.replace(old, new))


def install(tree):
    tactic = tree / "interactive/src/runtime/half_join/tactic.rs"
    lookup = tactic.with_suffix("") / "lookup.rs"
    binary = tactic.parent.parent / "join.rs"
    shutil.copy(bench / "measure.rs", tactic.with_suffix(""))
    edit(tactic, "mod lookup;", "mod lookup;\n#[cfg(test)] mod measure;")
    for path, limits in [(tactic, [(5, 20), (7, 18)]), (binary, [(3, 16), (4, 16), (7, 18)])]:
        for small, bits in limits:
            edit(path, "if cfg!(test) { %d } else { 1 << %d }" % (small, bits), f"1 << {bits}")

    # Keep all variants in one binary. Only change how positions reach the projector.
    edit(tactic, "if self.batches.len() == 1 &&",
         'if measure::MODE.get() != "stock" && self.batches.len() == 1 &&')
    edit(lookup, "if rows.is_sorted_by_key(|r| r.0) {", """
    let mode = super::measure::MODE.get();
    if mode == "global" { rows.sort_unstable_by_key(|r| r.0); }
    if mode == "global" || (mode != "force" && mode != "find" && rows.is_sorted_by_key(|r| r.0)) {""")
    edit(lookup, "if run.len() > chunks.len()",
         'if mode != "force" && mode != "find" && run.len() > chunks.len()')
    edit(lookup, "bucket.sort_unstable_by_key(|r| r.0);",
         'if mode != "find" { bucket.sort_unstable_by_key(|r| r.0); }')
    edit(lookup, "ids.clear();", """
        if super::measure::MODE.get() == "find" {
            super::measure::find(c, bucket, &chunks[c].ids(), &mut hits);
            return;
        }
        ids.clear();""")


def run(tree, out):
    env = dict(os.environ, CARGO_TARGET_DIR=str(out / "build"), CARGO_PROFILE_RELEASE_LTO="false",
               CARGO_PROFILE_RELEASE_DEBUG="false", CARGO_PROFILE_RELEASE_CODEGEN_UNITS="16")
    if not (tree / "Cargo.lock").exists():
        subprocess.run(["cargo", "generate-lockfile"], cwd=tree, env=env, check=True)
    with (out / "run.log").open("w") as log:
        subprocess.run(["cargo", "test", "--locked", "--release", "-p", "interactive", "--lib",
                        "measure::compare", "--", "--nocapture", "--test-threads=1"],
                       stdout=log, cwd=tree, env=env, check=True)
    shutil.copy(tree / "Cargo.lock", out / "Cargo.lock")


def summarize(out):
    samples = {}
    with (out / "run.log").open() as log:
        for row in csv.DictReader(line[7:] for line in log if line.startswith("sample,")):
            key = tuple(row[k] for k in ("case", "layout", "mode", "raw", "net"))
            samples.setdefault(key, []).append(int(row["ns"]))
    reps = int(os.environ.get("REPS", "9"))
    if not samples or reps < 1 or any(len(v) != reps for v in samples.values()):
        raise ValueError("Missing samples, see run.log")
    medians = {}
    with (out / "raw.csv").open("w", newline="") as dest:
        writer = csv.writer(dest, lineterminator="\n")
        writer.writerow(["case", "layout", "mode", "raw", "net"] + [f"ns{i+1}" for i in range(reps)])
        for key, values in sorted(samples.items()):
            writer.writerow([*key, *values])
            case, layout, mode, _, _ = key
            medians.setdefault((case, layout), {})[mode] = statistics.median(values) / 1e3
    columns = ["stock", "global", "force", "bucket", "find", "binary"]
    print("median us          ", " ".join(f"{k:>8}" for k in columns))
    for key, modes in medians.items():
        print(f"{'/'.join(key):19}", " ".join(f"{modes[k]:8.1f}" if k in modes else "       -" for k in columns))


if __name__ == "__main__":
    bench = Path(__file__).resolve().parent
    root = bench.parents[2]
    out = Path(sys.argv[1] if len(sys.argv) > 1 else "target/half-join").resolve()
    out.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory() as tmp:
        tree = Path(tmp) / "dd"
        shutil.copytree(root, tree, ignore=shutil.ignore_patterns(".git", "target"))
        install(tree)
        run(tree, out)
    summarize(out)
