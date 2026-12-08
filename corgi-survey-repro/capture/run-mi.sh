#!/bin/bash
# Item merge (i7880331a: merge-items 7880331a with CorgiChunk::merge switched to merge_items) against
# the positions merge (r7ff9efe1), fresh builds; LDBC mixed SF0.1 and SF1, interleaved, on mini-02.
set -eu
cd "$(dirname "$0")"
export PYTHONHASHSEED=0
order="r7ff9efe1-mi1a i7880331a-mi1a i7880331a-mi1b r7ff9efe1-mi1b"
for scale in sf01 sf1; do
  for run in $order; do
    python3 benchmark.py "$scale-bench" --run "${run%-*}" "${run#*-}"
  done
done
echo ALL-DONE
