// Runs every project of the playground, and checks what the page relies on: `node test.mjs`
import fs from 'node:fs';
import assert from 'node:assert/strict';
const read = file => String(fs.readFileSync(new URL(file, import.meta.url)));
const { Session, readLog, tapeEvents, labels, upgradeFeeds, namesOf, connect, isScene, Scene, fit, isHtml, propertyOf } = new Function(`${read('../engine.js')}\n${read('session.js')}\n${read('scene.js')}\n${read('html.js')}\nreturn { Session, readLog, tapeEvents, labels, upgradeFeeds, namesOf, connect, isScene, Scene, fit, isHtml, propertyOf };`)();
const module = new WebAssembly.Module(fs.readFileSync(new URL('../ddir.wasm', import.meta.url)));
const names = namesOf(connect(module));
const projects = JSON.parse(read('projects/projects.json'));
const programs = Object.fromEntries(Object.entries(projects).map(([id, p]) => [id, [{ name: 'host', text: read('host.ddp') }, ...p.programs.map(file => { const name = file.match(/([^/]+)\.ddp$/)[1]; return { name, text: read(`projects/${file}`), bindings: p.bindings[name] }; })]]));

// Run a project with the mouse doing something at some steps, {step: {mouse, buttons, keys, motion}}.
const quiet = { mouse: null, buttons: [], keys: [], motion: [] };
function run(id, end, doing = {}, by = end + 1) {
  const s = new Session(module, programs[id]), tape = Array.from({ length: end + 1 }, (_, t) => ({ ...quiet, ...doing[t] })), changes = [];
  const log = readLog(names, read(`projects/${id}/inputs.log`));
  assert.deepEqual(log.notes, []);
  for (let from = -1; from < end; from += by) {
    const to = Math.min(end, from + by), r = s.more([...log.events.filter(e => e.t > from && e.t <= to), ...tapeEvents(tape, from, to)], to);
    assert.deepEqual(r.notes, []); changes.push(...r.changes);
  }
  return Object.assign((name, t) => at(changes, name, t), { s, changes });
}
function at(changes, name, t) { // the rows of a collection at a step
  const rows = new Map();
  for (const c of changes) if (c.name === name && c.t <= t) rows.set(c.text, (rows.get(c.text) ?? 0) + c.diff);
  return [...rows].filter(r => r[1]).map(([text, n]) => n === 1 ? text : `${n} * ${text}`).sort();
}
const drag = (button, ...squares) => ({ motion: squares.slice(1).map((to, i) => ({ button, shift: 0, from: squares[i], to })) });
const cells = (...squares) => squares.map(([x, y]) => `((${x}, ${y}), ())`).sort();

// Every output has rows, once the mouse has drawn and erased.
for (const id of Object.keys(projects)) {
  const r = run(id, 3, { 1: { mouse: [9, 9], ...drag(0, [9, 9], [12, 9]) }, 2: { ...drag(2, [9, 9], [9, 9]), html: { bounds: [500, 400], pointer: [-1, -1], fields: [["1"]] } } });
  for (const c of r.s.collections.filter(c => !c.input && c.program !== 'host')) assert([0, 1, 2, 3].some(t => r(c.name, t).length), `${id}: ${c.name} has rows`);
}

// Session releases the server's read handles after installing all bindings.
// Check both a bound output and an output read only by the page.
{
  const text = 'input rows : (int, ()); output copy = rows;';
  const s = new Session(module, [{ name: 'a', text: 'feed rows : (int, ()); output copy = rows;' }, { name: 'b', text, bindings: { rows: 'a::copy' } }]);
  for (const output of ['a::copy', 'b::copy']) {
    assert.throws(() => s.call('load', `late\trows=${output}\n${text}`, 1), /compaction frontier/);
  }
}

// The glider moves by (1, 1) every 4 steps, whether run at once or a step at a time, and wraps around.
const start = [[0, 2], [1, 0], [1, 2], [2, 1], [2, 2]], whole = run('glider', 640), steps = run('glider', 40, {}, 1);
assert.deepEqual(whole('life::cells', 0), cells(...start));
assert.deepEqual(whole('life::cells', 4), cells(...start.map(([x, y]) => [x + 1, y + 1])));
assert.deepEqual(whole('life::cells', 640), cells(...start));
for (let t = 0; t <= 40; t++) for (const name of ['life::cells', 'life::near', 'paint::screen']) assert.deepEqual(steps(name, t), whole(name, t));

// The brush covers a sweep with no gaps, in every direction, from one end to the other, and a click.
for (const [dx, dy] of [[9, 4], [-9, 4], [4, -9], [-4, -9], [7, 7], [0, 5], [-6, 0], [0, 0]]) {
  const got = run('glider', 0, { 0: drag(0, [15, 10], [15 + dx, 10 + dy]) })('brush::drawn', 0), n = Math.max(Math.abs(dx), Math.abs(dy));
  assert.equal(got.length, n + 1, `${dx}, ${dy}: ${got}`);
  const points = got.map(r => r.match(/\d+/g).map(Number)).sort((a, b) => Math.abs(a[0] - 15) + Math.abs(a[1] - 10) - Math.abs(b[0] - 15) - Math.abs(b[1] - 10));
  assert.deepEqual([points[0], points.at(-1)], [[15, 10], [15 + dx, 10 + dy]]);
  points.slice(1).forEach((p, i) => assert(Math.max(Math.abs(p[0] - points[i][0]), Math.abs(p[1] - points[i][1])) === 1));
}
// Going back over a line erases all of it, on the board or off it.
for (let x = -4; x < 36; x += 3) for (let y = -3; y < 23; y += 2) assert.deepEqual(run('blank', 1, { 0: drag(0, [6, 5], [x, y]), 1: drag(2, [x, y], [6, 5]) })('main::ink', 1), [], `(6, 5) to (${x}, ${y})`);
const off = run('glider', 0, { 0: drag(0, [2, 5], [-3, 5]) });
assert.deepEqual(off('brush::drawn', 0), cells([0, 5], [1, 5], [2, 5]));

// In Life, a drawing is there for its step, and then lives by the rules: two cells die, three blink.
const blink = run('glider', 6, { 4: drag(0, [20, 10], [22, 10]) }), pair = run('glider', 6, { 4: drag(0, [20, 10], [21, 10]) });
assert.deepEqual(blink('life::cells', 3), whole('life::cells', 3));
for (const [t, more] of [[4, [[20, 10], [21, 10], [22, 10]]], [5, [[21, 9], [21, 10], [21, 11]]]]) assert.deepEqual(blink('life::cells', t), [...whole('life::cells', t), ...cells(...more)].sort());
assert.deepEqual(pair('life::cells', 5), whole('life::cells', 5));
// Erasing takes away a cell, drawn or not, with the right button or with Shift, and an empty square stays empty.
const taps = button => ({ motion: [...drag(button, [2, 3], [2, 3]).motion, ...drag(button, [25, 15], [25, 15]).motion] });
for (const how of [taps(2), { motion: taps(0).motion.map(m => ({ ...m, shift: 1 })) }]) {
  const r = run('glider', 4, { 4: how });
  assert.deepEqual(r('life::cells', 4), whole('life::cells', 4).filter(c => c !== '((2, 3), ())'));
  assert.deepEqual(r('brush::drawn', 4), []);
}

// Within a step the order counts: draw, erase in the middle, and draw one again.
const mixed = run('blank', 1, { 0: { motion: [[0, 1, 5], [2, 2, 4], [0, 3, 3]].flatMap(([b, x, u]) => drag(b, [x, 7], [u, 7]).motion) } });
for (const t of [0, 1]) assert.deepEqual(mixed('main::ink', t), cells([1, 7], [3, 7], [5, 7]));

// In the lantern, a drawing stays until it is erased, walls make the way longer, and the mouse may leave.
const lit = run('lantern', 5, { 0: { mouse: [7, 5] }, 2: { mouse: [8, 5] }, 3: drag(0, [2, 2], [4, 2]), 5: drag(2, [3, 2], [3, 2]) });
assert(lit('lantern::distance', 0).includes('((9, 5), 8)'));
assert.deepEqual(lit('lantern::distance', 1), []);
assert(lit('lantern::distance', 2).includes('((9, 5), 1)'), 'the lamp shines from a wall');
const walls = lit('lantern::stone', 2);
assert.deepEqual(lit('lantern::stone', 4), [...walls, ...cells([2, 2], [3, 2], [4, 2])].sort());
assert.deepEqual(lit('lantern::stone', 5), [...walls, ...cells([2, 2], [4, 2])].sort());

// Rows that no longer fit are left out and noted. Mistakes name their program and line.
const { notes, changes } = new Session(module, [{ name: 'p', text: 'feed a : (int, int); output b = a;' }]).more([...readLog(names, '0 p.a + (1, 2)\n0 p.gone + (1, 2)\n0 p.a + ("x", 2)').events], 0);
assert.deepEqual([notes.map(n => n.line), at(changes, 'p::b', 0)], [[2, 3], ['(1, 2)']]);
assert.deepEqual(readLog(names, 'nonsense\n\n3 p.a - 2 * (1, 2) -- why').notes.map(n => n.line), [1]);
// A string may hold what would otherwise be a bracket or a comment.
assert.deepEqual(labels(names, 'input a : (int, int);\noutput b = a | inspect("{"); -- } input x\ninput c : (int, int);\nlet d = c | inspect("-- }") | map((k, v) -> # {\n (k, v));\ninput e : (int, int);'), ['a', 'c', 'e']);
assert.deepEqual(readLog(names, '0 p.a + (1, "x -- y") -- note "z"').events.map(e => e.text), ['(1, "x -- y")']);
const fails = programs => { try { new Session(module, programs); } catch (e) { return e; } assert.fail('should not install'); };
const a = { name: 'a', text: 'input x : (int, ());\noutput y = x;', bindings: { x: 'b::y' } }, b = { ...a, name: 'b', bindings: { x: 'a::y' } };
assert.match(fails([a, b]).message, /circle/);
assert.match(fails([{ ...a, bindings: { x: 'b::z' } }, { name: 'b', text: 'feed x : (int, ()); output y = x;' }]).message, /no such output/);
assert.match(fails([a]).message, /no such output/); // also when its whole program is gone
assert.equal(fails([{ name: 'c', text: 'input x : (int, ());\n\noutput y = z;' }]).line, 3);

// Names may be in any script, and `é` typed as one character or as two is one name.
const e = '\u{e9}', ee = 'e\u{301}';
const words = [
  { name: `${e}t${e}`, text: `enum État = pay${ee} int | 未払い;\nfeed v${ee}lo : (int, État); feed 0 as n : (int, int);\noutput 数量 = v${e}lo;\noutput m = n;` },
  { name: '図', text: `func f<K> { input left : (K, int); output right = left; }\ninput m${ee}t${ee} as x : (int, int);\noutput 高さ = x;`, bindings: { [`m${e}t${e}`]: `${e}t${e}::m` } },
];
assert.deepEqual(labels(names, words[1].text), [`m${e}t${e}`]);
assert.deepEqual(labels(names, words[0].text), []);
assert.deepEqual(labels(names, words[0].text, 'feed'), [`v${e}lo`, '0']);
const old = 'func f { input x : int; output y = x; }\n-- input x\ninput 0 as rows : int; input data : (int, ());';
assert.equal(upgradeFeeds(old, names, { data: 'p::out' }), old.replace('input 0', 'feed 0'));
assert.equal(upgradeFeeds(old), old.replace('input 0', 'feed 0').replace('input data', 'feed data'));
const log = readLog(names, `0 ${ee}t${e}.v${ee}lo + (1, pay${ee}(3))\n0 ${e}t${e}.0 + (4, 5)`), said = new Session(module, words).more(log.events, 0);
assert.deepEqual([log.notes, said.notes, at(said.changes, `${e}t${e}::数量`, 0), at(said.changes, '図::高さ', 0)], [[], [], [`(1, pay${e}(3))`], ['(4, 5)']]);
assert.equal(fails([{ name: '図', text: 'input 数 : (int, ());\n\noutput y = 量;' }]).line, 3);

// Scenes. This stands in for the GPU and keeps what is written to its buffers. Nothing is drawn here.
Object.assign(globalThis, { GPUBufferUsage: {} });
function fakeGpu() {
  const gpu = { writes: 0, made: 0, pipeline: { getBindGroupLayout() {} } };
  gpu.device = {
    createBuffer({ size }) { gpu.made++; return { size, floats: new Float32Array(size / 4), destroy() { this.floats = null; } }; },
    createBindGroup: ({ entries }) => entries.map(e => e.resource.buffer),
    queue: { writeBuffer(buffer, start, data, from, count) { gpu.writes++; buffer.floats.set(data.subarray(from, from + count), start / 4); } },
  };
  return gpu;
}
// A scene that goes from step to step of a run, as the page does. Wherever it goes, and by whatever way, the
// buffers must hold the rows of that step, each once, at the front.
function viewer(changes, name, gpu = fakeGpu(), scene = new Scene(gpu)) {
  let now = -1;
  return Object.assign(t => {
    for (const c of changes) if (c.name === name && c.t > Math.min(now, t) && c.t <= Math.max(now, t)) scene.moved.add(c.text);
    now = t;
    const rows = new Map(), want = [], held = [];
    for (const c of changes) if (c.name === name && c.t <= t) rows.set(c.text, { row: c, n: (rows.get(c.text)?.n ?? 0) + c.diff });
    const { writes, made } = gpu, sent = scene.update(rows);
    for (const { row: { sort: [mesh, kind, ...numbers] }, n } of rows.values()) if (n > 0) want.push(`${kind === 2 ? '' : mesh} ${kind} ${[...new Float32Array(numbers)]}`);
    for (const [mesh, pools] of scene.meshes) pools.forEach((pool, kind) => {
      assert.equal(pools.group[kind], pool.buffer);
      for (let i = 0; i < pool.count; i++) held.push(`${mesh} ${kind} ${[...pool.buffer.floats.subarray(i * pool.width, (i + 1) * pool.width)]}`);
    });
    for (const numbers of scene.cameras.values()) held.push(` 2 ${[...new Float32Array(numbers)]}`);
    assert.deepEqual(held.sort(), want.sort(), `${name} at step ${t}`);
    return { sent, writes: gpu.writes - writes, made: gpu.made - made };
  }, { scene });
}

// While the herd stands still, turning the camera sends no triangle and no instance, forward or back.
const herd = programs.herd.find(p => p.name === 'herd'), { text } = herd, turn = { 2: drag(0, [50, 50], [60, 50]), 3: drag(0, [60, 50], [70, 55]), 4: drag(2, [70, 55], [70, 45]) };
herd.text = text.replace('input clock', 'feed clock');
const still = run('herd', 5, turn), look = viewer(still.changes, 'view::scene'), quietly = { sent: [0, 0], writes: 0, made: 0 };
herd.text = text;
assert(isScene(still.s.collections.find(c => c.name === 'view::scene').is) && !isScene(still.s.collections.find(c => c.name === 'models::ground').is));
assert(look(0).sent.every(bytes => bytes > 0));
const views = [1, 2, 3, 4, 5, 0, 4].map(t => { assert.deepEqual(look(t), quietly); return `${look.scene.cameras.keys().next().value}`; });
assert.equal(new Set(views).size, 4);
// While it walks, only its own instances are sent, in place, and no buffer is made.
const walk = run('herd', 60, turn), follow = viewer(walk.changes, 'view::scene'), bones = 5 * 19 * 15 * 4;
follow(0);
for (const t of [1, 2, 3, 4, 40, 7, 60, 59, 0]) { const { sent, made } = follow(t); assert.deepEqual([sent, made], [[0, bones], 0]); }
// Going back to a step leaves the picture it had, and a run of other programs sends what differs.
const places = p => at(walk.changes, 'view::scene', p).length;
follow(9); follow.scene.recount(); assert.equal(follow.scene.moved.size, places(9)); assert.deepEqual(follow(9), quietly);

// Any rows may come and go, in any mixture. A row counts once if it is there at all, and an empty mesh gives back its buffers.
const part = n => n % 3 ? `${n % 4}, Triangle((${n}, 0, 0), (0, 1, 0), (0, 0, 1), (9, 9, 9))` : `${n % 4}, Instance((${n}, 0, 0), ((1, 0, 0), (0, 1, 0), (0, 0, 1)), (9, 9, 9))`;
let seed = 7; const random = n => (seed = seed * 48271 % 2147483647) % n;
const mixture = [], counts = Array(200).fill(0);
for (let t = 0; t < 60; t++) for (let i = random(4) ? random(12) : 0; i >= 0; i--) { const n = random(200), to = random(4) - 1; if (to !== counts[n]) mixture.push(`${t} p.parts ${to > counts[n] ? '+' : '-'} ${Math.abs(to - counts[n])} * (${part(n)})`); counts[n] = to; }
counts.forEach((n, i) => { if (n) mixture.push(`60 p.parts ${n < 0 ? '+' : '-'} ${Math.abs(n)} * (${part(i)})`); });
const kinds = 'type P = (int, int, int); enum Part = Triangle (P, P, P, P) | Instance (P, (P, P, P), P) | Camera (P, P, int, P); feed parts : (int, Part); output scene = parts;';
const mixed3d = new Session(module, [{ name: 'p', text: kinds }]).more(readLog(names, mixture.join('\n')).events, 60), roam = viewer(mixed3d.changes, 'p::scene');
assert.deepEqual(mixed3d.notes, []);
for (let i = 0; i < 300; i++) roam(random(61));
roam(60); assert.equal(roam.scene.meshes.size, 0);

// A mesh is any 64-bit integer, exactly. Beside each of these is another that is the same as a floating-point number.
const pairs = [['9007199254740992', '9007199254740993'], ['-9007199254740993', '-9007199254740992'], ['9223372036854775806', '9223372036854775807'], ['-9223372036854775808', '-9223372036854775807']];
for (const [one, other] of pairs) {
  const triangle = 'Triangle((0, 0, 0), (1, 0, 0), (0, 1, 0), (9, 9, 9))', instance = 'Instance((0, 0, 0), ((1, 0, 0), (0, 1, 0), (0, 0, 1)), (9, 9, 9))';
  const log = `0 p.parts + (${one}, ${triangle})\n0 p.parts + (${other}, ${instance})\n1 p.parts + (${other}, ${triangle})\n2 p.parts - (${one}, ${triangle})`;
  const { notes, changes } = new Session(module, [{ name: 'p', text: kinds }]).more(readLog(names, log).events, 2), scene = new Scene(fakeGpu()), rows = new Map(), held = [];
  assert.deepEqual(notes, []);
  for (const t of [0, 1, 2]) {
    for (const c of changes) if (c.name === 'p::scene' && c.t === t) { rows.set(c.text, { row: c, n: c.diff }); scene.moved.add(c.text); }
    scene.update(rows);
    held.push([scene.triangles, Object.fromEntries([...scene.meshes].map(([mesh, pools]) => [mesh, pools.map(p => p.count)]))]);
  }
  assert.deepEqual(held, [[0, { [one]: [1, 0], [other]: [0, 1] }], [1, { [one]: [1, 0], [other]: [1, 1] }], [1, { [other]: [1, 1] }]]);
}

// A picture keeps its shape within the GPU's limit, whichever side is long.
for (const [width, sides, size] of [[1000, [160, 100], [1000, 625]], [2000, [1, 200], [41, 8192]], [2000, [200, 1], [2000, 10]], [20000, [200, 1], [8192, 41]], [20000, [1, 1], [8192, 8192]], [100, [200, 1], [100, 1]], [0, [32, 20], [1, 1]]]) assert.deepEqual(fit(width, sides, 8192), size);
// Hide the sign only when formatting rounds the value to zero.
for (const [n, label] of [[-0.0000001, '0'], [-0.0000005, '-0.000001'], [-3, '-3']])
  assert.deepEqual(propertyOf([1, 3, n]), [1, 'text', label]);

// Catch moves the same button. A click wins, and a second click starts over.
{
  const event = (x, y, target = 0) => ({ html: { bounds: [604, 392], pointer: [x, y], target } });
  const r = run('catch', 3, { 0:event(-1, -1), 1:event(302, 196), 2:event(302, 196, 1), 3:event(302, 196, 1) });
  assert(isHtml(r.s.collections.find(c => c.name === 'catch::html').is));
  assert(r('catch::html', 0).includes('(1, Position(302, 196))'));
  assert(r('catch::html', 1).includes('(1, Position(454, 138))'));
  assert(r('catch::html', 2).includes('(3, Label("You caught me!"))'));
  assert(r('catch::html', 3).includes('(1, Label("Catch me"))'));
  assert.throws(() => propertyOf([1, 0, 0, 1, ...Buffer.from('script'), -Infinity]), /Unsupported element/);
  assert.throws(() => propertyOf([1, 1, ...Buffer.from('onclick'), -Infinity, -Infinity]), /Unsupported attribute/);
}

// One edit, a cycle, undo and redo, and a rectangular paste. Replay in one batch must
// produce the same HTML at every step as feeding one event at a time.
{
  const events = [
    {}, {target:38, key:'click'}, {key:'Enter', fields:[['4']]}, {target:38, key:'click'},
    {fields:[['=E4']]}, {key:'z', modifier:true}, {key:'redo'}, {key:'reset'},
    {key:'paste', fields:[['3','5','=average(B4:C4)*2+min(2,3)'], ['🦕','=A0','=1/0'], ['=SUM(', '=-(2+4)*50%', '=MAX(1,2)']]}
  ].map(html => ({html}));
  const batch = run('sheet', events.length - 1, events), single = run('sheet', events.length - 1, events, 1);
  assert(isHtml(batch.s.collections.find(c => c.name === 'view::html').is));
  for (const t of events.keys()) assert.deepEqual(batch('view::html', t), single('view::html', t));
  const expect = (t, id, value) => assert(batch('view::html', t).includes(`(${id}, ${value})`), `step ${t}, node ${id}, expected ${value}`);
  expect(0, 125, 'Decimal(15657.4)');
  expect(2, 41, 'Decimal(2880.0)');
  assert(!batch.changes.some(c => c.t === 2 && c.name === 'parse::operations'));
  assert.deepEqual(batch.changes.filter(c => c.t === 2 && c.name === 'parse::literals')
    .map(c => [c.diff, ...c.sort]).sort(), [[-1, 38, 2, 0], [1, 38, 4, 0]]);
  assert.deepEqual(batch('navigation::selected', 2), ['(50, ())']);
  expect(4, 41, 'Label("#CYCLE!")');
  expect(5, 41, 'Decimal(2880.0)');
  expect(6, 41, 'Label("#CYCLE!")');
  expect(7, 41, 'Decimal(1440.0)');
  expect(8, 40, 'Decimal(10.0)');
  expect(8, 51, 'Label("#REF!")');
  expect(8, 52, 'Label("#DIV/0!")');
  expect(8, 62, 'Label("#FORMULA!")');
  expect(8, 63, 'Decimal(-3.0)');
  expect(8, 64, 'Decimal(2.0)');
  const label = batch.changes.find(c => c.name === 'view::html' && c.t === 8 && c.sort[0] === 50 && c.sort[1] === 2 && c.diff > 0);
  assert.deepEqual(propertyOf(label.sort), [50, 'text', '🦕']);
}
// Nested aggregates, reversed ranges, precedence, error values and a reference retraction.
{
  const r = run('sheet', 3, {
    1: {html:{key:'paste', fields:[
      ['=sum(D4:B4,MIN(C4,D4))', '=-(3+2)*2+1.5E+1', '=12/3/2', '=1--2*3'],
      ['=SUM(A1:B2+1)', '=1e999', '=SUM(1,,2)', '=SUM(' + 'A1:L40,'.repeat(9) + '2)'],
      ['=B4', '=1/0', '=SUM(B4:B4)', '=' + '('.repeat(65) + '1' + ')'.repeat(65)],
      ['=1e308*10', '=1/(0*-1)', '-0', '=0*-1', '=E7+1', '=1/A99']
    ]}},
    2: {html:{key:'change', fields:[['=1']]}},
    3: {html:{key:'undo'}}
  });
  const rows = r('view::html', 1);
  for (const [id, n] of [[41,108], [42,5], [43,2], [44,7], [65,2], [67,2], [79,0], [80,0]])
    assert(rows.includes(`(${id}, Decimal(${n}.0))`), `node ${id}`);
  for (const [id, e] of [[53,'FORMULA'], [54,'NUM'], [55,'FORMULA'], [56,'SIZE'], [66,'DIV/0'], [68,'SIZE'],
                         [77,'NUM'], [78,'DIV/0'], [81,'NUM'], [82,'REF']])
    assert(rows.includes(`(${id}, Label("#${e}!"))`), `node ${id}`);
  assert(r('sheet::related', 1).includes('(38, 0)'));
  assert(!r('sheet::related', 2).includes('(38, 0)'));
  assert.deepEqual(r('sheet::related', 1), r('sheet::related', 3));
}
console.log('the playground works');
