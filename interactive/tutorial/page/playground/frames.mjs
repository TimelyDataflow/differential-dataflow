// Run with "node frames.mjs" after building ddir.wasm.
import fs from 'node:fs';
import assert from 'node:assert/strict';
const read = file => String(fs.readFileSync(new URL(file, import.meta.url)));
const { Session, readLog, tapeEvents, connect, readFrame, takeFrames, CHANGE } = new Function(`${read('../engine.js')}\n${read('../frames.js')}\n${read('session.js')}\nreturn { Session, readLog, tapeEvents, connect, readFrame, takeFrames, CHANGE };`)();
const module = new WebAssembly.Module(fs.readFileSync(new URL('../ddir.wasm', import.meta.url)));

// Consume one column directly. Herd's Instance variant has a position (x, y, z).
// Accumulate each insertion and retraction into a running sum of x coordinates.
let sum = 0, count = 0;
function positions({ name, vals, diffs }) {
  if (name !== 'view::scene') return;
  const x = vals.arms[1].fields[0].fields[0].data;
  if (vals.tag !== undefined && vals.tag !== 1) return;
  for (let i = 0; i < diffs.length; i++) {
    if (vals.tags && vals.tags[i] !== 1) continue;
    count += Number(diffs[i]);
    sum += Number(diffs[i]) * x[vals.ranks ? vals.ranks[i] : i];
  }
}

// The text reader keeps floats as their spelling. Compare exact numbers, including signed zero.
function row(...items) {
  return JSON.stringify(items, (_, v) => {
    if (typeof v === 'bigint') return String(v);
    if (v?.float) v = Number(v.float);
    return Object.is(v, -0) ? '-0.0' : v;
  });
}
const quiet = { mouse: null, buttons: [], keys: [], motion: [] };
const drag = { ...quiet, motion: [{ button: 0, shift: 0, from: [9, 9], to: [12, 9] }] };
const tape = [quiet, quiet, drag, { ...quiet, html: { bounds: [500, 400], pointer: [12, 13], fields: [['abc', 'z']] } }];
for (const [id, p] of Object.entries(JSON.parse(read('projects/projects.json')))) {
  const programs = [{ name: 'host', text: read('host.ddp') }, ...p.programs.map(file => {
    const name = file.match(/([^/]+)\.ddp$/)[1];
    return { name, text: read('projects/' + file), bindings: p.bindings[name] };
  })];
  if (id === 'herd' && process.argv.includes('--time')) {
    // Time dataflow execution and the construction of each API's return value.
    // Leave event generation, retention and rendering outside the timed region.
    const readings = Array(301).fill(quiet);
    for (const op of ['more', 'moreFrames', 'moreFrames', 'more']) {
      const s = new Session(module, programs), samples = [];
      const initial = readLog(s.names, read('projects/herd/inputs.log')).events;
      for (let t = 0; t < readings.length; t++) {
        const events = [...(t ? [] : initial), ...tapeEvents(readings, t - 1, t)];
        const start = performance.now();
        const result = s[op](events, t);
        const elapsed = performance.now() - start;
        if (t > 50) samples.push(elapsed);
        assert.deepEqual(result.notes, []);
      }
      samples.sort((a, b) => a - b);
      console.log(op, 'median ms per call', (samples[124] + samples[125]) / 2);
    }
  }
  const text = new Session(module, programs), binary = new Session(module, programs);
  const log = readLog(text.names, read(`projects/${id}/inputs.log`));
  assert.deepEqual(log.notes, []);
  for (const [from, to] of [[-1, 0], [0, 1], [1, 3]]) {
    const events = [...log.events.filter(e => from < e.t && e.t <= to), ...tapeEvents(tape, from, to)];
    const { reply, notes } = text.advance(events, to, 'run');
    const r = binary.moreFrames(events, to);
    assert.deepEqual(notes, []);
    assert.deepEqual(r.notes, []);
    const expected = reply.split('\n').filter(Boolean).map(line => {
      const [, program, output, key, val, time, diff] = line.match(CHANGE), mine = text.languages[program];
      return row(program + '::' + output, mine.read(key), mine.read(val ?? 'tuple()'), BigInt(time), BigInt(diff ?? 1));
    });
    const actual = [];
    for (const f of r.frames) {
      positions(f);
      for (let i = 0; i < f.rows; i++) actual.push(row(f.name, f.keys.get(i), f.vals.get(i), f.times[0][i], f.diffs[i]));
    }
    assert.deepEqual(actual.sort(), expected.sort(), id + ' through ' + to);
    if (id === 'herd') console.log({ to, rows: actual.length, meanX: sum / count, textBytes: Buffer.byteLength(reply),
      frameBytes: r.frames.reduce((n, f) => n + f.bytes.length, 0) });
  }
}

// Each output frame can outlive the next run, Wasm memory growth and the sending worker.
{
  const s = new Session(module, [{ name: 'p', text: 'input rows : (int, ()); output copy = rows;' }]);
  const event = { t: 0, name: 'p.rows', text: '(42, ())', diff: 1 };
  const { frames: [f] } = s.moreFrames([event], 0);
  assert.equal(s.moreFrames([{ ...event, t: 1, diff: -1 }], 1).frames[0].diffs[0], -1n);
  s.memory.grow(1);
  assert.equal(f.keys.get(0), 42n);
  assert.equal(f.diffs[0], 1n);
  assert.equal(f.times[0][0], 0n);
  const bytes = structuredClone(f.bytes, { transfer: [f.bytes.buffer] });
  const copy = readFrame(f.name, bytes);
  assert.equal(copy.keys.get(0), 42n);
  assert.equal(copy.diffs.buffer, bytes.buffer);
  assert.equal(copy.times[0].buffer, bytes.buffer);
}

// Native frame time lanes and full signed integer range. Keep the frames across a later call.
const instance = new WebAssembly.Instance(module, {}), call = connect(module, instance);
call('load', 'p\ninput data : (int, List(int)); output rows = data;', 2);
const directory = call('run_frames', '1,2\np\tdata\t0,0\t-9223372036854775808 val=list() diff=-3\np\tdata\t1,2\t9223372036854775807 val=list(5,6) diff=4');
const saved = takeFrames(instance.exports.memory, directory);
assert.equal(call('run_frames', '2,3'), '');
const rows = saved.flatMap(f => Array.from(f.diffs, (d, i) => [f.keys.get(i), f.vals.get(i).list, d, ...f.times.map(t => t[i])]));
assert.deepEqual(rows.sort(), [[-9223372036854775808n, [], -3n, 0n, 0n], [9223372036854775807n, [5n, 6n], 4n, 1n, 2n]]);
console.log('All project outputs match, and the two-lane round trip passed.');
