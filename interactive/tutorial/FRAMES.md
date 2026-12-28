# Typed output prototype

Run the consumer and compare all the playground projects with the text path.

```sh
interactive/tutorial/build-wasm.sh
node interactive/tutorial/page/playground/frames.mjs --time
```

[The example](page/playground/frames.mjs) maintains the mean x coordinate of Herd's instances directly from a column of doubles.
It applies each signed change, including retractions.
Drop `--time` to skip timing the two APIs.

## Read the changes

Load [frames.js](page/frames.js) alongside [engine.js](page/engine.js) and [session.js](page/playground/session.js).
Choose one method per step.
The playground UI still calls `more`.
The prototype uses `moreFrames` on the same session and inputs.

```js
const { frames, changes, notes } = session.moreFrames(events, to);
for (const f of frames) {
  if (f.name !== 'view::scene') continue;
  for (let i = 0; i < f.rows; i++) {
    console.log(f.times[0][i], f.diffs[i], f.keys.get(i), f.vals.get(i));
  }
}
```

`changes` holds the accepted inputs.
`frames` holds all output changes, with zero or more frames per output.
Each call drains the taps once.
Readers can share the resulting frames.

Each frame uses the [native server's data payload](../src/runtime/frame.rs).
Times are one `BigUint64Array` per coordinate and diffs are a `BigInt64Array`.
Keys and values are self-describing Corgi columns.
A column has a `kind`, a row count `rows` and a `get(i)` for inspecting individual values.
Use the columns directly for bulk reads.

| Kind | Storage |
| --- | --- |
| int | `base` plus unsigned offsets in `data`, or just `base` when `data` is null. The accessor returns a BigInt. |
| float | `data` is a Float64Array. |
| tuple | `fields` share the parent's indexing. Unit has no fields. |
| list | The range [`end(i-1)`, `end(i)`) indexes `values`. |
| sum | For a constant `tag`, index `arms[tag]` by row. Otherwise index `arms[tags[i]]` by `ranks[i]`. |

## Ownership and cost

`run_frames` encodes one frame per output chunk and returns a short text directory of output names, addresses and byte lengths.
The Rust host owns those buffers until the next run or finish.
JavaScript copies each frame once into an aligned, independent `Uint8Array`.
The typed arrays view those bytes.
Mixed sums also allocate one rank per row to permit random access.
The reader assumes trusted frames and a little-endian host.

For a worker boundary, transfer `f.bytes.buffer` with `f.name` and reconstruct the views with `readFrame(name, new Uint8Array(buffer))`.
The accessor functions themselves cannot be cloned.
The caller chooses how much history to retain.

The comparison reports payload sizes excluding the directory.
Timing includes execution, feeding, and producing each return value.
The text path builds display strings and sort keys for every output row.
The binary path stops after constructing the column views.
Neither measurement includes rendering or replay storage.

The next decision is whether clients need a borrowed, synchronous view into Wasm as well as an owned frame.
An owned frame can survive Wasm memory growth, outlive the run and cross a worker boundary.
A borrowed view could avoid the copy for clients that finish reading before the next Wasm call.
