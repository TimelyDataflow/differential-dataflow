# Experimental paging for DDIR

This is a research implementation for testing arrangements larger than a
worker's memory allowance. The feature, settings and scratch format can
change or disappear. The default build keeps the original resident chunks.

## Try it

From the workspace root, force each settled chunk to spill as soon as it
has no pins. This small example should return 42 and print spill traffic
on stderr when the workers exit.

```sh
cargo build -p ddir-server --features interactive/experimental-pager
DDIR_RAM_BUDGET=0 DDIR_PAGER_STATS=1 DDIR_WORKERS=2 \
DDIR_BIND=127.0.0.1:0 DDIR_WS_BIND=127.0.0.1:0 \
"${CARGO_TARGET_DIR:-target}/debug/ddir_server" <<'END'
load u begin
let a = input "a" : (int, ());
let b = input "b" : (int, ());
output "both" = a + b;
u end-load
feed u a 42 time=7
seal u a 10
seal u b 8
spin
peek u::both 42 as-of 7
exit
END
```

For a normal workload, set `DDIR_RAM_BUDGET` to a byte count **per worker**.
For example, 134217728 on four workers targets 512 MiB in total. Leaving
it unset skips enrollment. Use a default build for a resident control
because the experimental build still changes the in-memory representation.
Setting `DDIR_PAGER_STATS` prints the bytes written and requested and the
number of read requests for each worker that spilled. These counts include
file cache hits.

## Where to look

- [Ownership and pins](src/runtime/chunk/pager.rs). Settling registers each
  shared entry once. An idle queue holds weak references. The last pin
  makes a frame eligible for eviction. A pin can outlive every chunk handle.
  A full copy and partial copies can coexist, each with stable row positions.
- [Layout](src/runtime/chunk/pager/image.rs). The first eviction records
  the exchange encoding of keys, values, times and diffs plus any routing
  hashes. Each block keeps the smaller of its raw and LZ4 representations.
  The block target of 16 KiB before compression estimates a row count.
  Actual sizes vary and the file has no page alignment requirement.
- [Scratch space](src/runtime/chunk/pager/store.rs). One temporary file
  per worker, opened on demand. A clean eviction reuses the original
  extent. The last owner returns it to the free list. The file can retain
  its high-water size until all extents are free.

Scans and maintenance can read a whole extent. For a batch of sorted
identifiers, the directory selects every overlapping block, including all
parts of a run that crosses a cut. Operators still check the keys. Touching
misses can share a file request up to 256 KiB, with larger single blocks
allowed. The pins and eviction decisions remain per block.

## Limits

The budget charges the encoded size of resident columns, routing hashes
and block directories. Pins and directories can exceed it. The pager has
no control over other owners of shared columns, input sorting, merge and
decode buffers, index bookkeeping, allocator overhead or the kernel's
file cache. Process memory can substantially exceed the target.

I/O is synchronous and blocks the worker. Use a temporary directory with
sufficient space. An I/O or decode failure panics the worker. There is
no durability or restart protocol.

To exercise the lifetime and layout tests and run the existing library
tests with aggressive eviction, use

```sh
DDIR_RAM_BUDGET=0 cargo test -p interactive --features experimental-pager --lib
```
