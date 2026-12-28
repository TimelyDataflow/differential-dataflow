// Wasm keeps these buffers until the next run or finish.
// Copy each frame once so it can outlive the session or be transferred to another worker.
function takeFrames(memory, directory) {
  return directory.split('\n').filter(Boolean).map(line => {
    const [name, at, size] = line.split('\t');
    const bytes = new Uint8Array(memory.buffer, Number(at), Number(size));
    return readFrame(name, bytes.slice());
  });
}

// A binary data frame from our own DDIR instance. See interactive/src/runtime/frame.rs.
// The Uint8Array owns an aligned byte image. Views share it and require a little-endian host.
// This reader trusts the producer, including row counts and offsets.
function readFrame(name, bytes) {
  let pos = 0;
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  const word = () => { const x = view.getBigUint64(pos, true); pos += 8; return x; };
  const count = () => Number(word());
  function lane(Type, n) {
    const data = new Type(bytes.buffer, bytes.byteOffset + pos, n);
    pos += Math.ceil(data.byteLength / 8) * 8;
    return data;
  }
  // Wire codes from corgi/src/rest/format.rs. Codes 5 through 8 give the offset width.
  const widths = [Uint8Array, BigUint64Array, Float64Array, null, null, Uint8Array, Uint16Array, Uint32Array, BigUint64Array];
  const rows = count(), width = count(), keyBytes = count(), valBytes = count();

  // A CORGIAR2 image has descriptors in breadth-first order, then controls, then leaves.
  function column(size) {
    const end = pos + size;
    if (word() !== 0x3252414947524f43n || count() !== rows) throw Error('Bad CORGIAR2 header');
    const root = { rows }, nodes = [root];
    for (const node of nodes) {
      const kind = count(), code = count();
      node.kind = ['int', 'tuple', 'list', 'sum'][kind];
      node.code = code;
      if (kind === 0) {
        if (code === 2) node.kind = 'float';
        else node.base = code >= 5 ? BigInt.asIntN(64, word()) : 0n;
      } else if (kind === 2) {
        if (code === 2) node.stride = count();
        nodes.push(node.values = {});
      } else if (kind === 1 || kind === 3) {
        const children = Array.from({ length: code }, () => ({}));
        for (const child of children) nodes.push(child);
        if (kind === 1) node.fields = children;
        else {
          node.arms = children;
          if (count()) node.tag = count();
        }
      } else throw Error('Unknown column kind');
    }

    // Controls give the row count of each child. Only explicit tags need a rank index.
    for (const c of nodes) {
      const n = c.rows;
      if (c.kind === 'tuple') {
        for (const f of c.fields) f.rows = n;
        c.get = i => ({ tuple: c.fields.map(f => f.get(i)) });
      } else if (c.kind === 'list') {
        if (c.code === 2) c.end = i => (i + 1) * c.stride;
        else {
          const offsets = lane(widths[c.code], n);
          if (c.code < 2) { // Older frames store lengths.
            let end = 0;
            c.ends = Float64Array.from(offsets, x => end += Number(x));
          } else c.ends = offsets;
          c.end = i => i < 0 ? 0 : Number(c.ends[i]);
        }
        c.values.rows = c.end(n - 1);
        c.get = i => {
          const start = c.end(i - 1);
          return { list: Array.from({ length: c.end(i) - start }, (_, j) => c.values.get(start + j)) };
        };
      } else if (c.kind === 'sum') {
        for (const a of c.arms) a.rows = 0;
        if (c.tag === undefined) {
          c.tags = lane(Uint8Array, n);
          c.ranks = Uint32Array.from(c.tags, tag => c.arms[tag].rows++);
          c.get = i => ({ tag: c.tags[i], of: c.arms[c.tags[i]].get(c.ranks[i]) });
        } else {
          c.arms[c.tag].rows = n;
          c.get = i => ({ tag: c.tag, of: c.arms[c.tag].get(i) });
        }
      }
    }
    for (const c of nodes) {
      if (c.kind === 'float') {
        c.data = lane(Float64Array, c.rows);
        c.get = i => c.data[i];
      } else if (c.kind === 'int') {
        c.data = c.code === 9 ? null : lane(widths[c.code], c.rows);
        c.get = c.data ? i => c.base + BigInt(c.data[i]) : () => c.base;
      }
    }
    if (pos !== end) throw Error('Unexpected column size');
    return root;
  }

  const keys = column(keyBytes), vals = column(valBytes);
  const diffs = lane(BigInt64Array, rows), times = Array.from({ length: width }, () => lane(BigUint64Array, rows));
  if (pos !== bytes.byteLength) throw Error('Unexpected frame size');
  return { name, bytes, rows, keys, vals, diffs, times };
}
