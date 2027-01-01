// Runs DDIR, compiled to WebAssembly (ddir.wasm), for the tutorial and the playground.
// This file uses nothing outside itself, so that a page can hand its text to a worker.

// DDIR reads the names, as this browser's Unicode may be older than its own: `nameIn(text)` is the name
// that text starts with, in the one spelling that DDIR keeps and reports, or ''; and the rest of the text.
// `call` is a connection to use for this and nothing else, as a mistake in a program would stop it.
function namesOf(call) {
  const nameIn = text => { const reply = call('name', text), end = reply.indexOf('\n'); return [reply.slice(0, end), reply.slice(end + 1)]; };
  // Text that should be a name and no more, as DDIR spells it; anything else, as it is.
  const spelled = text => { const [name, rest] = nameIn(text); return rest ? text : name; };
  return { nameIn, spelled };
}

// Text without its comments. A string may hold a `--`, and stays as it is.
const uncomment = text => text.replace(/("[^"]*")|--.*/g, '$1');

// Root declarations only. Strings and comments may hold brackets, and # starts a lambda comment.
function* ports(text, names) {
  let depth = 0;
  for (const m of text.matchAll(/"[^"]*"|--.*|#.*|[{}]|(?<![^\s;{}])(input|feed)\s+(\d*)/g)) {
    if (m[0] === '{') depth++;
    else if (m[0] === '}') depth--;
    else if (!depth && m[1]) {
      const label = m[2] || names?.nameIn(text.slice(m.index + m[0].length))[0];
      yield { kind: m[1], label, at: m.index };
    }
  }
}

// Before `feed`, a saved program used `input` for both. Tutorial programs have no bindings.
function upgradeFeeds(text, names, bindings = {}) {
  for (const { kind, label, at } of [...ports(text, names)].reverse()) {
    if (kind !== 'input' || (Object.hasOwn(bindings, label) && bindings[label])) continue;
    text = text.slice(0, at) + 'feed' + text.slice(at + kind.length);
  }
  return text;
}

// --- Values. DDP writes (1, "a"); DDIR's feeds and reads write tuple(1,list(97)).
// Each program has its own enums, and the order of an enum's variants is part of a value.
function language({ nameIn, spelled }, program) {
  const enums = []; // [[variant name, has a payload], ...] for each enum declared in the program
  const bare = uncomment(program);
  for (const [, name, body] of bare.matchAll(/(?<![^\s;{}])(?:enum|type)\s+([^\s=]+)\s*=([^;]*);/g)) {
    const parts = []; let depth = 0, at = 0;
    for (let i = 0; i < body.length; i++) {
      if ('(<'.includes(body[i])) depth++; if (')>'.includes(body[i])) depth--;
      if (body[i] === '|' && !depth) { parts.push(body.slice(at, i)); at = i + 1; }
    }
    if (at) enums.push(Object.assign([...parts, body.slice(at)].map(p => { const [name, rest] = nameIn(p.trim()); return [name, rest.trim() !== '']; }), { name: spelled(name) }));
  }
  enums.push(Object.assign([['Some', true], ['None', false]], { name: 'Option' }));

  // A reader for both spellings. It returns numbers, {tuple}, {list} and {tag, of}.
  function read(text) {
    let at = 0;
    const skip = () => { while (/\s/.test(text[at] ?? '')) at++; };
    const fail = what => { throw Error(`${what} in ${text.trim()}`); };
    const items = end => { const out = []; skip(); while (text[at] !== end) { out.push(value()); skip(); if (text[at] === ',') { at++; skip(); } else if (text[at] !== end) fail(`Expected , or ${end}`); } at++; return out; };
    function value() {
      skip();
      const rest = text.slice(at);
      let m = rest.match(/^-?\d+(\.\d+)?(e[+-]?\d+)?|^-?(inf|NaN)/);
      if (m && (!m[3] || m[0] !== m[3] || nameIn(rest)[0] === m[3])) { at += m[0].length; return m[1] || m[2] || m[3] ? { float: m[0] } : BigInt(m[0]); }
      if ((m = rest.match(/^"([^"]*)"/))) { at += m[0].length; return { list: [...new TextEncoder().encode(m[1])].map(BigInt) }; }
      if (rest[0] === '(') { at++; return { tuple: items(')') }; }
      if (rest[0] === '[') { at++; return { list: items(']') }; }
      if ((m = rest.match(/^(tuple|list|inject)\(/))) { at += m[0].length; const inner = items(')'); return m[1] === 'inject' ? { tag: Number(inner[0]), of: inner[1] } : { [m[1]]: inner }; }
      const [name, after] = nameIn(rest);
      if (name) {
        at += rest.length - after.length;
        const tag = enums.map(e => e.findIndex(v => v[0] === name)).find(i => i >= 0);
        if (tag === undefined) fail(`No variant ${name}`);
        skip();
        return { tag, of: text[at] === '(' ? (at++, (p => p.length === 1 ? p[0] : { tuple: p })(items(')'))) : { tuple: [] } };
      }
      fail(rest ? `Did not expect ${rest[0]}` : 'Something is missing');
    }
    const v = value(); skip();
    if (at < text.length) fail(`Did not expect ${text[at]}`);
    return v;
  }
  const feed = v => typeof v === 'bigint' ? String(v) : v.float ?? (v.tuple ? `tuple(${v.tuple.map(feed)})` : v.list ? `list(${v.list.map(feed)})` : `inject(${v.tag},${feed(v.of)})`);
  function show(v) {
    if (typeof v === 'bigint') return String(v);
    if (v.float) return v.float;
    if (v.tuple) return `(${v.tuple.map(show).join(', ')})`;
    if (v.list) {
      const codes = v.list.every(x => typeof x === 'bigint' && x > 31n && x < 127n) ? String.fromCharCode(...v.list.map(Number)) : '';
      return /[A-Za-z]/.test(codes) ? `"${codes}"` : `[${v.list.map(show).join(', ')}]`;
    }
    const bare = v.of.tuple?.length === 0, e = enums.find(e => e[v.tag] && e[v.tag][1] !== bare);
    return (e ? e[v.tag][0] : `variant ${v.tag}`) + (bare ? '' : v.of.tuple ? show(v.of) : `(${show(v.of)})`);
  }
  const flat = v => typeof v === 'bigint' ? [Number(v)] : v.float ? [Number(v.float)] : v.tuple ? v.tuple.flatMap(flat) : v.list ? [...v.list.flatMap(flat), -Infinity] : [v.tag, ...flat(v.of)];
  const row = (key, val) => ({ text: show({ tuple: [key, val] }), sort: flat({ tuple: [key, val] }) });

  // --- Shapes. DDIR reports Int, List<Int> and {A | B}; DDP writes int, List(int) and an enum's name.
  function shapeOf(text) {
    let at = 0;
    const take = s => { while (text[at] === ' ') at++; if (!text.startsWith(s, at)) return false; at += s.length; return true; };
    const some = (sep, end) => { const out = []; while (!take(end)) { out.push(one()); take(sep); } return out; };
    const one = () => take('Int') ? { is: 'int' } : take('Float') ? { is: 'float' } : take('List<') ? { is: 'list', of: some(',', '>')[0] }
      : take('(') ? { is: 'tuple', of: some(',', ')') } : take('{') ? { is: 'sum', of: some('|', '}') } : (at = text.length, { is: text });
    return one();
  }
  const empty = s => s.is === 'tuple' && !s.of.length;
  const enumOf = s => enums.find(e => e.length === s.of.length && e.every((v, i) => v[1] !== empty(s.of[i])));
  // Write a shape in DDP, with `sum` to write an enum: by default, as its name.
  function spell(s, sum = s => enumOf(s)?.name ?? 'enum') {
    const inner = s => spell(s, sum);
    return s.is === 'list' ? `List(${inner(s.of)})` : s.is === 'tuple' ? `(${s.of.map(inner).join(', ')})` : s.is === 'sum' ? sum(s, inner) : s.is;
  }
  const forms = (s, inner, name) => s.of.map(of => empty(of) ? '' : ' ' + inner(of)).map((of, i) => name(i) + of).join(' | ');
  // A shape with each enum written out, so that two programs' shapes can be compared.
  const inFull = s => spell(s, (s, inner) => `{${forms(s, inner, i => enumOf(s)?.[i][0] ?? 'variant ' + i)}}`);
  // A shape with a new name for each enum, declared in `types`.
  const declare = (s, types) => spell(s, (s, inner) => { const body = forms(s, inner, i => `V${types.length}_${i}`); return `E${types.push(`enum E${types.length} = ${body};\n`) - 1}`; });
  const fits = (v, s) => s.is === 'int' ? typeof v === 'bigint' : s.is === 'float' ? typeof v === 'bigint' || !!v.float : s.is === 'list' ? !!v.list && v.list.every(x => fits(x, s.of))
    : s.is === 'tuple' ? v.tuple?.length === s.of.length && v.tuple.every((x, i) => fits(x, s.of[i])) : s.is === 'sum' ? !!v.of && !!s.of[v.tag] && fits(v.of, s.of[v.tag]) : true;
  return { read, feed, row, shapeOf, spell, inFull, declare, fits };
}

// --- Calls into the module. A panic stops an instance, so each program gets a new one.
function connect(module, instance = new WebAssembly.Instance(module, {})) {
  const ddir = instance.exports;
  const reply = () => new TextDecoder().decode(new Uint8Array(ddir.memory.buffer, ddir.reply(), ddir.reply_len()));
  return (name, text, ...more) => {
    const data = new TextEncoder().encode(text), at = ddir.input(data.length);
    new Uint8Array(ddir.memory.buffer, at, data.length).set(data);
    let failed;
    try { failed = ddir[name](...more); } catch (e) { throw Error(reply() || e.message); }
    if (failed) throw Error(reply());
    return reply();
  };
}

// --- Where in the program an error is, as a line number from 1, or undefined.
function locate(module, { nameIn }, program, width, message) {
  const said = tidy(message).match(/^the `.` on line (\d+) /);
  if (said) return Number(said[1]);
  const line = at => at >= 0 ? program.slice(0, at).split('\n').length : undefined;
  const first = at => { for (let m; (m = program.slice(at).match(/^(\s+|--.*)/));) at += m[0].length; return line(at); };
  // The ends of the top-level statements.
  const ends = []; let depth = 0;
  for (let i = 0; i < program.length; i++) {
    if (program.startsWith('--', i)) { while (i < program.length && program[i] !== '\n') i++; continue; }
    if (program[i] === '"') { i = program.indexOf('"', i + 1); if (i < 0) break; continue; }
    if ('({['.includes(program[i])) depth++; if (')}]'.includes(program[i])) depth--;
    if (!depth && (program[i] === ';' || program[i] === '}' && !/^\s*;/.test(program.slice(i + 1)))) ends.push(i + 1);
  }
  ends.push(program.length);
  const parses = n => { try { connect(module)('parse', program.slice(0, ends[n])); return true; } catch { return false; } };
  if (!parses(ends.length - 1)) { // the first statement that does not parse
    let good = -1, bad = ends.length - 1;
    while (bad - good > 1) { const mid = (good + bad) >> 1; if (parses(mid)) good = mid; else bad = mid; }
    return first(good < 0 ? 0 : ends[good]);
  }
  let m = message.match(/`let .*? = input in ([\s\S]*?)`: /);
  if (m) { // a lambda: look for its body, whatever its spacing
    const body = m[1].replace(/\s+/g, ''), where = [];
    const packed = program.split('').filter((c, i) => /\s/.test(c) ? false : (where.push(i), true)).join('');
    const at = packed.indexOf('->' + body);
    if (at >= 0) return line(where[at]);
  }
  const bare = message.match(/bare name `([^`]+)` is not local to `::([^`]+)`/);
  if ((m = bare ?? message.match(/unresolved name `([^`]+)`/))) {
    // An outer declaration can precede or follow the use. Start inside the named scope.
    const path = bare ? bare[2].split('::') : [];
    const code = program.replace(/"[^"]*"|--.*|#.*/g, s => ' '.repeat(s.length));
    for (let at = 0; at < code.length;) {
      const [name, after] = nameIn(code.slice(at));
      if (path.length) {
        if (name === path[0] && /^\s*(?:=\s*(?:region|loop)|:)\s*\{/.test(after)) path.shift();
      } else if (name === m[1] && !code.slice(0, at).trimEnd().endsWith('::')) return line(at);
      at = name ? code.length - after.length : at + 1;
    }
    return;
  }
  // Otherwise, the first statement after which the same complaint appears.
  const complaint = tidy(message);
  for (let n = 0; n < ends.length; n++) {
    let same = false;
    try { connect(module)('load', 'page\n' + program.slice(0, ends[n]), width); } catch (e) { same = tidy(e.message) === complaint; }
    if (same) return first(n ? ends[n - 1] : 0);
  }
}
const tidy = message => message.replace(/^panicked at [^\n]*:\n/, '').replace(/^assertion `left == right` failed: /, '').replace(/\n +left: [\s\S]*/, '')
  .replace(/corgi program `let (.*?) = input in ([\s\S]*?)`: (?:\d+:\d+: )?([\s\S]*)/, '$3\nin ($1 -> $2)').replace(/^program "[^"]*"( is not valid)?: ((conflicting|unknown) shapes: )?/, '').replace(/\broot\/([^\s/]+\/)*n\d+: /g, '');

// A line of the reply to `run`: program, output, key, value, time, diff.
const CHANGE = /^(.*?)\t(.*?)\t(\S+)(?: val=(\S+))?(?: time=(\S+))(?: diff=(\S+))?$/;

// Runs one DDIR program on one log of rows.
//
// job:    {program, log, width, horizon, still, answer}, with one horizon coordinate per time coordinate;
//         when still, the log's lines are plain rows with no times, all fed at time 0
//         answer, if present, is {program, log, names} to check the job against
// result: {inputs, outputs, fed, beyond, changes, mistakes, endless}, or {error, line, where} with where 'program', 'log',
//         'answers' when the outputs cannot be compared with the answer's, or 'page' when the
//         answer, or the program that compares the two, is itself at fault
//         fed, changes and mistakes hold {name, row, time, diff}; a row is {text, sort}
//         mistakes is what is left of the outputs after subtracting the answer's; to look for them, the
//         inputs end at the horizon and both programs run on, until they are done or for 100 more times.
//         DDIR gives only changes that are complete, so all it gives count, however late they are
//         endless is whether the program was then still busy, and the answer was not
//         beyond counts the log's rows past the horizon, which are not fed
function runDDIR(module, { program, log, width, horizon, still, answer }) {
  const names = namesOf(connect(module)), { nameIn, spelled } = names;
  // --- The run.
  const call = connect(module);
  const mine = language(names, program);
  const install = (name, program, { shapeOf, spell }, ...bindings) => {
    const about = call('load', [name, ...bindings].join('\t') + '\n' + program, width).split('\n').filter(Boolean).map(l => l.split('\t'));
    return ['input', 'output'].map(kind => about.filter(a => a[0] === kind).map(([, name, key, val]) => { const is = shapeOf(`(${key}, ${val})`); return { name, is, shape: spell(is) }; }));
  };
  let inputs, outputs;
  try { [inputs, outputs] = install('page', program, mine); }
  catch (e) { return { error: tidy(e.message), line: locate(module, names, program, width, e.message), where: 'program' }; }
  const lines = [];
  // Read a log for one program, in its language, and return the rows it feeds.
  function readLog(name, inputs, log, { read, feed, row, fits }) {
    const fed = []; let beyond = 0;
    for (const [i, text] of log.split('\n').entries()) {
      const clean = uncomment(text).trim();
      if (!clean) continue;
      try {
        const [first, rest] = still ? nameIn(clean) : [];
        const line = first ? `0 ${first} ${rest.replace(/^\s*(-?)/, (_, sign) => `${sign || '+'} `)}` : clean;
        const m = line.match(/^(\d+|\(\s*\d+(?:\s*,\s*\d+)*\s*\))\s+([^\s()+-]+)\s*([+-])\s*(?:(\d+)\s*\*\s*)?(.+)$/);
        if (!m || still && !first) throw Error(`Write a line as: ${still ? '' : width > 1 ? '(0, 0) ' : '0 '}${inputs[0]?.name ?? 'name'} ${still ? '' : '+ '}(key, value)`);
        const time = m[1].match(/\d+/g).map(Number), diff = Number(m[3] + (m[4] ?? 1)), to = spelled(m[2]), v = read(m[5]);
        if (time.length !== width) throw Error(width > 1 ? `A time here has ${width} parts, such as (0, 1)` : 'A time here is one number');
        if (!inputs.some(x => x.name === to)) throw Error(`The program does not read an input called ${to}`);
        if (v.tuple?.length !== 2) throw Error('A row is a pair: (key, value). Use () for no value');
        const input = inputs.find(x => x.name === to);
        if (!fits(v, input.is)) throw Error(`This row does not have the shape of ${to}, ${input.shape}`);
        if (time.some((t, l) => t > horizon[l])) { beyond++; continue; }
        lines.push(`${name}\t${to}\t${time}\t${feed(v.tuple[0])} val=${feed(v.tuple[1])} diff=${diff}`);
        fed.push({ name: to, row: row(...v.tuple), time, diff, line: i + 1 });
      } catch (e) { return { error: e.message, line: i + 1, where: 'log' }; }
    }
    return { fed, beyond };
  }
  const { fed, beyond, ...bad } = readLog('page', inputs, log, mine);
  if (bad.error) return bad;

  // To check, run the answer too, and have a third program subtract its outputs from these.
  if (answer) try {
    const wrong = error => ({ error, where: 'answers' }), theirs = language(names, answer.program), types = [], asked = answer.names?.map(spelled);
    const [takes, gives] = install('answer', answer.program, theirs);
    const { error } = readLog('answer', takes, answer.log, theirs);
    if (error) throw Error(`The answer's log: ${error}`);
    const unknown = asked?.find(name => !gives.some(o => o.name === name));
    if (unknown) throw Error(`The answer has no output called “${unknown}”.`);
    const wanted = gives.filter(o => asked?.includes(o.name) ?? true);
    for (const o of wanted) {
      const found = outputs.find(x => x.name === o.name), shape = theirs.inFull(o.is);
      if (!found) return wrong(`There is no output called “${o.name}” yet.`);
      if (mine.inFull(found.is) !== shape) return wrong(`The rows of “${o.name}” should have the shape ${shape}, and yours have ${mine.inFull(found.is)}.`);
    }
    let own = 'x'; // starts the names of its inputs, and of no output
    while (wanted.some(o => o.name.startsWith(own))) own += 'x';
    const minus = wanted.map((o, i) => { const shape = theirs.declare(o.is, types); return `input ${own}mine${i} : ${shape}; input ${own}right${i} : ${shape}; output ${o.name} = ${own}mine${i} - ${own}right${i};`; });
    install('check', types.join('') + minus.join('\n'), mine, ...wanted.flatMap((o, i) => [`${own}mine${i}=page::${o.name}`, `${own}right${i}=answer::${o.name}`]));
  } catch (e) { return { error: tidy(e.message), where: 'page' }; }
  let reply, busy = '';
  try {
    reply = call('run', [horizon.join(','), ...lines].join('\n'));
    if (answer) {
      const more = call('finish', horizon.map(t => t + 100).join(',')), end = more.indexOf('\n');
      busy = more.slice(0, end).split('\t'); reply += more.slice(end);
    }
  }
  catch (e) {
    // The reader's program is not to blame if it runs beside a copy of itself.
    const copy = { program, log }, tried = !answer || answer.program === program && answer.log === log;
    return { error: tidy(e.message), where: tried || runDDIR(module, { ...copy, width, horizon, still, answer: copy }).error ? 'log' : 'page' };
  }
  // Add up changes to the same row at the same time.
  const sums = new Map();
  for (const text of reply.split('\n').filter(Boolean)) {
    const [, from, name, key, val, time, diff] = text.match(CHANGE);
    const at = time.split(',').map(Number);
    if (!answer && at.some((t, l) => t > horizon[l])) continue;
    const id = [from, name, key, val, time].join('\t');
    if (sums.has(id)) sums.get(id).diff += Number(diff ?? 1);
    else sums.set(id, { from, name, row: mine.row(mine.read(key), mine.read(val ?? 'tuple()')), time: at, diff: Number(diff ?? 1) });
  }
  const changed = from => [...sums.values()].filter(c => c.diff && c.from === from);
  return { inputs, outputs, fed, beyond, changes: changed('page'), mistakes: changed('check'), endless: busy.includes('page') && !busy.includes('answer') };
}

// Lists of numbers in order: times, or the `sort` of rows.
function order(a, b) { for (let i = 0; i < a.length && i < b.length; i++) if (a[i] !== b[i]) return a[i] - b[i]; return a.length - b.length; }

// The rows of one output at one time: changes at or before it in every coordinate, added up.
function rowsAt(changes, name, point) {
  const rows = new Map();
  for (const c of changes) {
    if (c.name !== name || c.time.some((t, i) => t > point[i])) continue;
    const r = rows.get(c.row.text) ?? { row: c.row, weight: 0 };
    r.weight += c.diff;
    rows.set(c.row.text, r);
  }
  return [...rows.values()].filter(r => r.weight).sort((a, b) => order(a.row.sort, b.row.sort));
}
