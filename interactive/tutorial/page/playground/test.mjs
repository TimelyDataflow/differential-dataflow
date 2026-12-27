// Runs every project of the playground, and checks what the page relies on: `node test.mjs`
import fs from 'node:fs';
import assert from 'node:assert/strict';
const read = file => String(fs.readFileSync(new URL(file, import.meta.url)));
const { Session, readLog, tapeEvents, labels, namesOf, connect } = new Function(`${read('../engine.js')}\n${read('session.js')}\nreturn { Session, readLog, tapeEvents, labels, namesOf, connect };`)();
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
  return Object.assign((name, t) => at(changes, name, t), { s });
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
  const r = run(id, 3, { 1: { mouse: [9, 9], ...drag(0, [9, 9], [12, 9]) }, 2: { ...drag(2, [9, 9], [9, 9]) } });
  for (const c of r.s.collections.filter(c => !c.input && c.program !== 'host')) assert([0, 1, 2, 3].some(t => r(c.name, t).length), `${id}: ${c.name} has rows`);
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
const { notes, changes } = new Session(module, [{ name: 'p', text: 'input a : (int, int); output b = a;' }]).more([...readLog(names, '0 p.a + (1, 2)\n0 p.gone + (1, 2)\n0 p.a + ("x", 2)').events], 0);
assert.deepEqual([notes.map(n => n.line), at(changes, 'p::b', 0)], [[2, 3], ['(1, 2)']]);
assert.deepEqual(readLog(names, 'nonsense\n\n3 p.a - 2 * (1, 2) -- why').notes.map(n => n.line), [1]);
// A string may hold what would otherwise be a bracket or a comment.
assert.deepEqual(labels(names, 'input a : (int, int);\noutput b = a | inspect("{"); -- } input x\ninput c : (int, int);\nlet d = c | inspect("-- }") | map((k, v) -> # {\n (k, v));\ninput e : (int, int);'), ['a', 'c', 'e']);
assert.deepEqual(readLog(names, '0 p.a + (1, "x -- y") -- note "z"').events.map(e => e.text), ['(1, "x -- y")']);
const fails = programs => { try { new Session(module, programs); } catch (e) { return e; } assert.fail('should not install'); };
const a = { name: 'a', text: 'input x : (int, ());\noutput y = x;', bindings: { x: 'b::y' } }, b = { ...a, name: 'b', bindings: { x: 'a::y' } };
assert.match(fails([a, b]).message, /circle/);
assert.match(fails([{ ...a, bindings: { x: 'b::z' } }, { ...b, bindings: {} }]).message, /no such output/);
assert.match(fails([a]).message, /no such output/); // also when its whole program is gone
assert.equal(fails([{ name: 'c', text: 'input x : (int, ());\n\noutput y = z;' }]).line, 3);

// Names may be in any script, and `é` typed as one character or as two is one name.
const e = '\u{e9}', ee = 'e\u{301}';
const words = [
  { name: `${e}t${e}`, text: `enum État = pay${ee} int | 未払い;\ninput v${ee}lo : (int, État); input 0 as n : (int, int);\noutput 数量 = v${e}lo;\noutput m = n;` },
  { name: '図', text: `func f<K> { input left : (K, int); output right = left; }\ninput m${ee}t${ee} as x : (int, int);\noutput 高さ = x;`, bindings: { [`m${e}t${e}`]: `${e}t${e}::m` } },
];
assert.deepEqual(labels(names, words[1].text), [`m${e}t${e}`]);
assert.deepEqual(labels(names, words[0].text), [`v${e}lo`, '0']);
const log = readLog(names, `0 ${ee}t${e}.v${ee}lo + (1, pay${ee}(3))\n0 ${e}t${e}.0 + (4, 5)`), said = new Session(module, words).more(log.events, 0);
assert.deepEqual([log.notes, said.notes, at(said.changes, `${e}t${e}::数量`, 0), at(said.changes, '図::高さ', 0)], [[], [], [`(1, pay${e}(3))`], ['(4, 5)']]);
assert.equal(fails([{ name: '図', text: 'input 数 : (int, ());\n\noutput y = 量;' }]).line, 3);
console.log('the playground works');
