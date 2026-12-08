#!/bin/bash
# Positions merge (r7ff9efe1) against 9018d09e, 1993629c and 697cd04a, fresh builds; LDBC mixed; then the timer arm.
set -eu
cd "$(dirname "$0")"
export PYTHONHASHSEED=0
order="r7ff9efe1-s8a r9018d09e-s8a r1993629c-s8a r697cd04a-s8a r697cd04a-s8b r1993629c-s8b r9018d09e-s8b r7ff9efe1-s8b"
for scale in sf01 sf1; do
  for run in $order; do
    python3 benchmark.py "$scale-bench" --run "${run%-*}" "${run#*-}"
  done
done
python3 benchmark.py sf01-bench --run t7ff9efe1 m2
python3 benchmark.py sf1-bench --run t7ff9efe1 m2
echo ALL-DONE
