// One running copy of a project's programs, in one instance of DDIR. Uses engine.js.
//
// programs: [{name, text, bindings}], where bindings gives inputs, by label, the output each reads,
//           as `program::output`. An input without a binding is fed, and is written `program.input`.
class Session {
  // Install the programs, each after those it reads. Throws {program, line, message}.
  constructor(module, programs) {
    this.module = module;
    const instance = new WebAssembly.Instance(module, {});
    this.call = connect(module, instance);
    this.memory = instance.exports.memory;
    this.names = namesOf(connect(module));
    this.collections = []; // {name, program, input: is it fed, is, shape}
    this.languages = {};
    for (let left = programs; left.length;) {
      const ready = left.filter(p => !left.some(q => sources(this.names, p).some(([, from]) => from.split('::')[0] === q.name)));
      if (!ready.length) throw { program: left[0].name, message: `These programs read each other in a circle: ${left.map(p => p.name).join(', ')}` };
      for (const p of ready) this.install(p);
      left = left.filter(p => !ready.includes(p));
    }
  }

  install(p) {
    const mine = this.languages[p.name] = language(this.names, p.text);
    const bound = sources(this.names, p);
    for (const [label, from] of bound) if (!this.collections.some(c => !c.input && c.name === from)) throw { program: p.name, message: `The input ${label} reads ${from}, and there is no such output` };
    let reply;
    try { reply = this.call('load', [p.name, ...bound.map(b => b.join('='))].join('\t') + '\n' + p.text, 1); }
    catch (e) { throw { program: p.name, message: tidy(e.message), line: locate(this.module, this.names, p.text, 1, e.message) }; }
    for (const line of reply.split('\n').filter(Boolean)) {
      const [kind, name, key, val] = line.split('\t'), is = mine.shapeOf(`(${key}, ${val})`), input = kind === 'input';
      this.collections.push({ name: p.name + (input ? '.' : '::') + name, program: p.name, input, is, shape: mine.spell(is) });
    }
  }

  // Feed events, {t, name, text, diff, line}, and run until the step `to` is done.
  // Events that do not fit the programs are left out, and reported in `notes`.
  more(events, to) {
    const { changes, notes, reply } = this.advance(events, to, 'run');
    for (const line of reply.split('\n').filter(Boolean)) {
      const [, program, output, key, val, time, diff] = line.match(CHANGE), mine = this.languages[program];
      changes.push({ name: `${program}::${output}`, t: Number(time), diff: Number(diff ?? 1), ...mine.row(mine.read(key), mine.read(val ?? 'tuple()')) });
    }
    return { changes, notes };
  }

  // As above, with input changes and a separate array of output frames. Requires frames.js.
  moreFrames(events, to) {
    const { changes, notes, reply } = this.advance(events, to, 'run_frames');
    const frames = reply.split('\n').filter(Boolean).map(line => {
      const [name, at, size] = line.split('\t');
      // Copy once so readers can retain the frame through later calls and Wasm memory growth.
      return readFrame(name, new Uint8Array(this.memory.buffer, Number(at), Number(size)).slice());
    });
    return { changes, notes, frames };
  }

  advance(events, to, op) {
    const lines = [String(to)], changes = [], notes = [];
    for (const { t, name, text, diff, line } of events) {
      try {
        const input = this.collections.find(c => c.input && c.name === name);
        if (!input) throw Error(`No program is waiting for ${name}`);
        const mine = this.languages[input.program], v = mine.read(text);
        if (!mine.fits(v, input.is)) throw Error(`This row does not have the shape of ${name}, ${input.shape}`);
        const [key, val] = v.tuple, row = mine.row(key, val);
        lines.push(`${name.replace('.', '\t')}\t${t}\t${mine.feed(key)} val=${mine.feed(val)} diff=${diff}`);
        changes.push({ name, t, diff, ...row });
      } catch (e) { notes.push({ line, name, message: e.message }); }
    }
    try { return { changes, notes, reply: this.call(op, lines.join('\n')) }; }
    catch (e) { throw { message: tidy(e.message) }; }
  }
}

// `names`, below, is from `namesOf`: DDIR says what a name is, and in which spelling it is kept.

// The labels of a program's inputs, but not of its functions', and the bindings of those that have one.
function labels(names, text) {
  // Strings and comments may hold brackets, and in a lambda # starts a comment too.
  const bare = text.replace(/"[^"]*"|--.*|#.*/g, ' '), found = []; let depth = 0;
  for (const m of bare.matchAll(/([{}])|(?<![^\s;{}])input\s+(\d*)/g)) {
    if (m[1]) depth += m[1] === '{' ? 1 : -1;
    else if (!depth) found.push(m[2] || names.nameIn(bare.slice(m.index + m[0].length))[0]);
  }
  return found.filter(Boolean);
}
const sources = (names, p) => { const read = labels(names, p.text); return Object.entries(p.bindings ?? {}).filter(([label, from]) => from && read.includes(label)); };

// The lines of a log, as events; a line that cannot be read becomes a note.
function readLog(names, log) {
  const events = [], notes = [];
  for (const [i, line] of log.split('\n').entries()) {
    const clean = uncomment(line).trim(), m = clean.match(/^(\d+)\s+([^\s.()+-]+)\.([^\s.()+-]+)\s*([+-])\s*(?:(\d+)\s*\*\s*)?(.+)$/);
    if (m) events.push({ t: Number(m[1]), name: `${names.spelled(m[2])}.${names.spelled(m[3])}`, diff: Number(m[4] + (m[5] ?? 1)), text: m[6], line: i + 1 });
    else if (clean) notes.push({ line: i + 1, message: 'Write a line as: 0 program.input + (key, value)' });
  }
  return { events, notes };
}

// What the browser observed, one reading for each step: {mouse: [x, y] or null, buttons, keys, motion},
// where motion is [{button, shift, from, to}], in order. This gives the changes to the host's inputs after the step
// `from` and up to `to`. Each reading replaces the one before it.
function tapeEvents(tape, from, to) {
  const square = ([x, y]) => `(${x}, ${y})`;
  const encode = s => `[${new TextEncoder().encode(s)}]`;
  function html({ target = 0, key = '', shift = false, modifier = false, fields = [], focus, bounds, pointer }) {
    const rows = [`action ((), (${target}, ${encode(key)}, ${+shift}, ${+modifier}))`];
    if (focus) rows.push(`focus ((), ${focus})`);
    if (bounds) rows.push(`bounds ((), ${square(bounds)})`);
    if (pointer) rows.push(`pointer ((), ${square(pointer)})`);
    fields.forEach((row, i) => row.forEach((s, j) => rows.push(`fields ((${i}, ${j}), ${encode(s)})`)));
    return rows;
  }
  const rows = t => t < 0 ? [] : [`clock (${t}, ())`, ...tape[t].html ? html(tape[t].html) : [], ...tape[t].mouse ? [`mouse (${square(tape[t].mouse)}, ())`] : [], ...tape[t].buttons.map(b => `buttons (${b}, ())`),
    ...tape[t].keys.map(k => `keys ("${k}", ())`), ...tape[t].motion.map((m, i) => `motion (${i}, (${m.button}, ${m.shift}, ${square(m.from)}, ${square(m.to)}))`)];
  const events = [];
  for (let t = from + 1; t <= to; t++) {
    const counts = new Map();
    for (const [list, diff] of [[rows(t - 1), -1], [rows(t), 1]]) for (const row of list) counts.set(row, (counts.get(row) ?? 0) + diff);
    for (const [row, diff] of counts) if (diff) { const cut = row.indexOf(' '); events.push({ t, name: `host.${row.slice(0, cut)}`, text: row.slice(cut + 1), diff }); }
  }
  return events;
}
