#!/bin/bash
# Measurement only: the head with corgi's `packed` disabled (it returns None at once), against the head.
set -u
export PATH=$HOME/.cargo/bin:$PATH CARGO_BUILD_JOBS=4 PYTHONHASHSEED=0
P=~/Projects/pr-1120
until mkdir $P/.bench-lock 2>/dev/null; do sleep 30; done
echo "session 7493b0c1: no-pack arm build and LDBC SF1 runs" > $P/.bench-lock/owner
busy() { ps aux -r | awk 'NR>1 && $3>20 {print "BUSY", $3, $11, $12, $13}' | head -3; }
uptime; busy
cd $P && rm -rf corgi-nopack inopack && cp -R ~/.cargo/git/checkouts/wip-79dc0ef9158dee05/915dfcc corgi-nopack && rsync -a --exclude target inew/ inopack/
python3 - <<'PY'
f = '/Users/mcsherry/Projects/pr-1120/corgi-nopack/corgi/src/flat/kernels/order/sort.rs'
s = open(f).read()
a = "    fn packed(&mut self, kids: &[usize], at: At, index: &[usize]) -> Option<(Vec<u64>, Vec<Packed>)> {\n"
assert s.count(a) == 1
s = s.replace(a, a + "        if true { return None; }\n")
open(f, 'w').write(s)
c = '/Users/mcsherry/Projects/pr-1120/inopack/Cargo.toml'
s = open(c).read() + '\n[patch."https://github.com/frankmcsherry/WIP"]\ncorgi = { path = "/Users/mcsherry/Projects/pr-1120/corgi-nopack/corgi" }\n'
open(c, 'w').write(s)
print("no-pack applied")
PY
(cd inopack && cargo build --release -p ddir-server > ../build-inopack.log 2>&1; tail -1 ../build-inopack.log; grep -E "^error" -A8 ../build-inopack.log | head -20)
for r in inew-e1 inopack-e1 inopack-e2 inew-e2; do busy; python3 bench_walls.py sf1-bench --run ${r%-*} ${r#*-}; done
busy
shasum -a 256 inopack/target/release/ddir_server inew/target/release/ddir_server
uptime
rm -rf $P/.bench-lock; echo released
