{
const $ = id => document.getElementById(id);
const esc = s => String(s).replace(/[&<>"']/g, c => `&#${c.charCodeAt(0)};`);
const same = (a, b) => a.length === b.length && a.every((x, i) => x === b[i]);

// --- What the reader has done: edits per lesson, and the tasks that passed.
const KEY = 'ddir-tutorial';
let saved = { version: 2, edits: {}, done: [] };
const restore = s => {
  if (!s?.edits || !Array.isArray(s.done)) return;
  saved = s;
  // Before version 2 every lesson had a log with times. Those logs do not fit the still lessons.
  if (saved.version !== 2) for (const l of LESSONS) if (l.still) delete saved.edits[l.id]?.log;
  saved.version = 2;
};
try { restore(JSON.parse(localStorage.getItem(KEY))); } catch {}
const save = () => { try { localStorage.setItem(KEY, JSON.stringify(saved)); } catch {} };

let lesson = LESSONS[0], result = null, point = [0], timer = 0, playing = 0;
const edits = () => saved.edits[lesson.id] ??= {};
const width = () => lesson.free ? edits().width ?? 1 : lesson.width;
const horizon = () => lesson.free && edits().end !== undefined ? Array(width()).fill(edits().end) : width() === lesson.horizon.length ? lesson.horizon : Array(width()).fill(3);
const names = () => lesson.axes ?? (lesson.free ? ['first', 'second'] : ['report', 'day']);

// --- DDIR, in a worker, so that a loop that never ends can be stopped.
let module, worker, waiting = new Map(), serial = 0;
function startWorker() {
  const code = `${runDDIR}\nlet m; onmessage = e => { if (e.data.module) m = e.data.module; else postMessage({ id: e.data.id, results: e.data.jobs.map(j => { try { return runDDIR(m, j); } catch (x) { return { error: x.message, where: 'program' }; } }) }); };`;
  worker = new Worker(URL.createObjectURL(new Blob([code], { type: 'text/javascript' })));
  worker.onmessage = e => { const w = waiting.get(e.data.id); waiting.delete(e.data.id); if (w) { clearTimeout(w.clock); w.done(e.data.results); } };
  worker.onerror = e => { $('at').textContent = 'DDIR could not start in this browser. ' + (e.message ?? ''); };
  worker.postMessage({ module });
}
function ask(jobs) {
  return new Promise(done => {
    const id = ++serial;
    const clock = setTimeout(() => { // stop everything, and tell everyone who is waiting
      worker.terminate();
      const all = [...waiting.values()]; waiting = new Map(); startWorker();
      for (const w of all) { clearTimeout(w.clock); w.done(w.jobs.map(() => ({ error: 'Stopped after 5 seconds. A loop here may never settle.', where: 'program' }))); }
    }, 5000);
    waiting.set(id, { done, clock, jobs });
    worker.postMessage({ id, jobs });
  });
}
const job = (program, log) => ({ program, log, width: width(), horizon: horizon(), still: lesson.still });

// --- Editors: a textarea over a coloured copy of its text.
let marks = new Map(); // for each log line, how its time compares with the chosen one: 'now' or 'later'
function paint(id, bad) {
  const box = $(id), words = id === 'log' && lesson.still ? /(--.*)|("[^"]*")|(^\s*\w+)/g : id === 'log' ? /(--.*)|("[^"]*")|(^\s*(?:\d+|\([\d\s,]*\)))/g : /(--.*)|("[^"]*")|\b(let|input|output|var|set|loop|region|func|call|enum|type|struct|in|match|inject)\b/g;
  box.previousElementSibling.innerHTML = box.value.split('\n').map((line, i) => {
    let html = '', at = 0;
    for (const m of line.matchAll(words)) { html += esc(line.slice(at, m.index)) + (m[1] ? `<i>${esc(m[1])}</i>` : m[2] ? `<u>${esc(m[2])}</u>` : `<b>${esc(m[3])}</b>`); at = m.index + m[0].length; }
    html += esc(line.slice(at));
    const when = bad === i + 1 ? 'bad' : id === 'log' ? marks.get(i + 1) : '';
    return when ? `<span class="${when}">${html || ' '}</span>` : html;
  }).join('\n') + '\n';
}
function complain(where, line, text) {
  for (const id of ['program', 'log']) { paint(id, id === where ? line : 0); $(id + '-error').textContent = id === where ? (line ? `Line ${line}: ` : '') + text : ''; }
}

// --- Running, and showing the result.
let latest = 0;
async function run() {
  if (!module) return;
  const mine = ++latest, [r] = await ask([job($('program').value, $('log').value)]);
  if (mine !== latest) return;
  complain(r.error && r.where, r.line, r.error);
  if (r.error) { if (result) $('at').textContent = 'The answers below are from before the mistake.'; else { $('at').textContent = ''; $('answers').innerHTML = ''; } return; }
  result = r;
  draw();
}
function soon() { clearTimeout(timer); timer = setTimeout(run, 350); }

const dots = list => { // one dot per change, or a number when there are many
  const add = list.filter(c => c.diff > 0).length, del = list.length - add;
  const some = (n, cls) => n > 6 ? `<em>${n}</em><i class="${cls}"></i>` : `<i class="${cls}"></i>`.repeat(n);
  return `<div>${some(add, '')}${some(del, 'del')}</div>`;
};
function draw() {
  const [rows, cols] = width() === 2 ? horizon() : [0, horizon()[0]], two = width() === 2, [down, across] = names();
  point = Array.from({ length: width() }, (_, i) => Math.min(point[i] ?? 0, horizon()[i]));
  let html = two ? `<span></span>${Array.from({ length: cols + 1 }, (_, c) => `<span class="top">${esc(across)} ${c}</span>`).join('')}` : '';
  for (let r = 0; r <= rows; r++) {
    if (two) html += `<span>${esc(down)} ${r}</span>`;
    for (let c = 0; c <= cols; c++) {
      const p = two ? [r, c] : [c], at = x => same(x.time, p), fed = result.fed.filter(at), out = result.changes.filter(at);
      html += `<button class="t${p.every((x, i) => x <= point[i]) ? ' in' : ''}" data-p="${p}" aria-pressed="${same(p, point)}" aria-label="Time ${p.join(', ')}: ${fed.length} changes in the log, ${out.length} in the answers">${two ? `(${p.join(', ')})` : c}${dots(fed)}${dots(out)}</button>`;
    }
  }
  const focus = document.activeElement?.dataset?.p, grid = $('cells');
  grid.style.gridTemplateColumns = (two ? 'max-content ' : '') + `repeat(${cols + 1},minmax(${two ? 58 : 44}px,1fr))`;
  grid.innerHTML = html;
  if (focus) grid.querySelector(`[data-p="${focus}"]`)?.focus({ preventScroll: true });
  marks = new Map(lesson.still ? [] : result.fed.map(f => [f.line, same(f.time, point) ? 'now' : f.time.some((t, i) => t > point[i]) ? 'later' : '']));
  paint('log');
  $('beyond').textContent = result.beyond ? `${result.beyond} ${result.beyond === 1 ? 'row' : 'rows'} in the log ${result.beyond === 1 ? 'comes' : 'come'} after the last time here, so DDIR did not get ${result.beyond === 1 ? 'it' : 'them'}.` : '';
  $('at').textContent = lesson.still ? 'Answers' : `Answers at ${two ? `${down} ${point[0]}, ${across} ${point[1]}` : `time ${point[0]}`}`;
  $('answers').innerHTML = result.outputs.map(o => {
    const list = rowsAt(result.changes, o.name, point);
    const head = `<div class="out"><h3>${esc(o.name)} <code>${esc(o.shape)}</code></h3>`;
    if (lesson.view === 'cells' && o.shape === '((int, int), ())') {
      const on = new Set(list.filter(r => r.weight).map(r => r.row.sort.join()));
      return head + `<div class="board" role="img" aria-label="${on.size} live cells">${Array.from({ length: 144 }, (_, i) => { const x = i % 12, y = (i - x) / 12; return `<i class="${on.has(`${x},${y}`) ? 'on' : x < 8 && y < 8 ? 'home' : ''}"></i>`; }).join('')}</div><p class="small" style="margin-top:6px">The shaded part is 8 by 8, with (0, 0) at the upper left.</p></div>`;
    }
    const signed = n => (n > 0 ? '+' : '−') + Math.abs(n);
    return head + `<ul>${list.slice(0, 40).map(r => {
      const now = lesson.still ? 0 : r.now; // nothing is new in data that holds still
      const note = !now ? '' : !r.weight ? 'gone' : r.weight === now && now > 0 ? 'new' : `${signed(now)} here`;
      const count = r.weight && r.weight !== 1 ? `count ${r.weight < 0 ? '−' : ''}${Math.abs(r.weight)}` : '';
      return `<li class="${!now ? '' : r.weight && now > 0 ? 'add' : r.weight ? '' : 'del'}"><span>${esc(r.row.text)}</span><span>${[count, note].filter(Boolean).join(', ')}</span></li>`;
    }).join('') || '<li><span class="small">No rows</span><span></span></li>'}</ul>${list.length > 40 ? `<p class="small">${list.length - 40} more rows</p>` : ''}</div>`;
  }).join('') || '<p>This program has no output yet.</p>';
}

// --- Checking a task: the reader's program and a solution must agree at every time, on two logs.
function difference(mine, right, wanted) {
  for (const name of wanted) if (!mine.outputs.some(o => o.name === name)) return `There is no output called “${name}” yet.`;
  const all = r => new Map(r.changes.filter(c => wanted.includes(c.name)).map(c => [[c.name, c.time, c.row.text].join('\t'), c]));
  const a = all(mine), b = all(right);
  const points = [...new Map([...a.values(), ...b.values()].map(c => [c.time.join(), c.time])).values()].sort((x, y) => { for (let i = 0; i < x.length; i++) if (x[i] !== y[i]) return x[i] - y[i]; return 0; });
  for (const p of points) for (const name of wanted) {
    const [x, y] = [mine, right].map(r => new Map(rowsAt(r.changes, name, p).map(r => [r.row.text, r.weight])));
    const when = lesson.still ? '' : `At time ${width() === 2 ? `(${p.join(', ')})` : p[0]}, `;
    for (const [row, n] of y) if (n !== (x.get(row) ?? 0)) return `${when}“${name}” should ${n ? 'have' : 'no longer have'} ${row}${n === 0 || n === 1 ? '' : ` with count ${n}`}. ${x.get(row) ? `Yours has it with count ${x.get(row)}.` : 'Yours does not.'}`;
    for (const [row, n] of x) if (n && !y.get(row)) return `${when}“${name}” has a row it should not have: ${row}.`;
  }
}
async function check() {
  const l = lesson, program = $('program').value, say = (good, html) => { if (l === lesson) { $('verdict').className = good ? 'good' : ''; $('verdict').innerHTML = html; } };
  say(false, 'Checking…');
  // Pairs of the reader's work and the right one: on two logs, or for a task about the log, just once.
  const logs = l.solutionLog ? [$('log').value] : [l.taskLog ?? l.log, l.extra];
  const r = await ask(logs.flatMap(log => [job(program, log), l.solutionLog ? job(l.program, l.solutionLog) : job(l.solution, log)]));
  if (r[0].error) return say(false, r[0].where === 'log' && l.taskLog ? `This does not work with the log for this task: ${esc(r[0].error)}` : esc(`The ${r[0].where} has a mistake. ${r[0].line ? `Line ${r[0].line}: ` : ''}${r[0].error}`));
  const wanted = l.check ?? r[1].outputs.map(o => o.name);
  for (const i of logs.keys()) {
    const mine = r[2 * i], right = r[2 * i + 1], wrong = mine.error ?? difference(mine, right, wanted);
    if (wrong) return say(false, i || l.taskLog ? `${i ? 'It works on the rows above, but not on these. ' : 'We ran it on this log. '}${esc(wrong)}<pre>${esc(logs[i])}</pre>` : esc(wrong));
  }
  if (!saved.done.includes(l.id)) saved.done.push(l.id);
  save(); list();
  say(true, `That is right.${l.solutionLog ? '' : ' We also tried it on other rows.'}`);
}

// --- Moving between lessons.
function list() {
  const parts = [...new Set(LESSONS.map(l => l.part))];
  $('list').innerHTML = parts.map(p => `<h3>${p}</h3>${LESSONS.filter(l => l.part === p).map(l => `<a href="#${l.id}"${l === lesson ? ' aria-current="page"' : ''} class="${saved.done.includes(l.id) ? 'done' : ''}">${l.title}</a>`).join('')}`).join('');
  $('pick').innerHTML = parts.map(p => `<optgroup label="${p}">${LESSONS.filter(l => l.part === p).map(l => `<option value="${l.id}"${l === lesson ? ' selected' : ''}>${l.title}${saved.done.includes(l.id) ? ' ✓' : ''}</option>`).join('')}</optgroup>`).join('');
}
function fill(program, log, keep = true) { // put text in the editors, and remember it
  if (program !== undefined) $('program').value = program;
  if (log !== undefined) $('log').value = log;
  if (keep) { Object.assign(edits(), { program: $('program').value, log: $('log').value }); save(); }
  complain(); run();
}
function open(id, move) {
  lesson = LESSONS.find(l => l.id === id) ?? LESSONS[0];
  stop(); result = null; marks = new Map(); latest++; point = lesson.at ?? Array(width()).fill(0);
  const e = saved.edits[lesson.id] ?? {}, i = LESSONS.indexOf(lesson);
  $('title').textContent = lesson.title; $('text').innerHTML = lesson.text;
  $('program').value = e.program ?? lesson.program; $('log').value = e.log ?? lesson.log;
  $('task').hidden = !lesson.task; $('ask').innerHTML = lesson.task ?? ''; $('hint-text').innerHTML = lesson.hint ?? '';
  $('hint-text').hidden = true; $('verdict').innerHTML = ''; $('answer').textContent = 'Show an answer'; mine = null;
  $('use-log').hidden = !lesson.taskLog; $('free').hidden = !lesson.free; $('play').hidden = lesson.horizon[0] < 12;
  $('check').textContent = lesson.solutionLog ? 'Check my log' : 'Check my program';
  $('log-title').textContent = lesson.still ? 'Input rows' : 'Log of input rows'; $('time').hidden = !!lesson.still;
  if (lesson.free) { $('width').value = width(); $('end').value = horizon()[0]; }
  for (const [a, l, arrow] of [['back', LESSONS[i - 1], '← '], ['next', LESSONS[i + 1], '']]) { $(a).hidden = !l; if (l) { $(a).href = '#' + l.id; $(a).textContent = arrow + l.title + (arrow ? '' : ' →'); } }
  list(); complain(); $('cells').innerHTML = ''; $('answers').innerHTML = '';
  if (module) $('at').textContent = '';
  if (move) { document.querySelector('main').scrollIntoView(); $('title').focus({ preventScroll: true }); }
  run();
}
function stop() { clearInterval(playing); playing = 0; $('play').textContent = 'Play'; }

let mine = null; // the reader's text, kept while an answer is shown
$('answer').onclick = () => {
  if (mine) { fill(...mine); mine = null; $('answer').textContent = 'Show an answer'; }
  else { const keep = [$('program').value, $('log').value]; fill(lesson.solution ?? lesson.program, lesson.solutionLog ?? lesson.taskLog, false); mine = keep; $('answer').textContent = 'Back to my program'; }
  $('verdict').innerHTML = ''; $('program').scrollIntoView({ block: 'center' });
};
$('hint').onclick = () => { $('hint-text').hidden = !$('hint-text').hidden; };
$('check').onclick = () => { if (module) check(); };
$('use-log').onclick = () => { fill(undefined, lesson.taskLog); $('log').scrollIntoView({ block: 'center' }); };
$('reset').onclick = () => { delete saved.edits[lesson.id]; save(); open(lesson.id); };
$('play').onclick = () => {
  if (playing) return stop();
  if (!result) return;
  if (point[0] >= horizon()[0]) point = [0];
  $('play').textContent = 'Stop';
  playing = setInterval(() => { if (point[0] >= horizon()[0]) return stop(); point = [point[0] + 1]; draw(); }, 300);
};
for (const id of ['program', 'log']) $(id).addEventListener('input', () => { Object.assign(edits(), { [id]: $(id).value }); save(); marks = new Map(); complain(); soon(); });
$('cells').addEventListener('click', e => { const b = e.target.closest('button'); if (b) { stop(); point = b.dataset.p.split(',').map(Number); draw(); } });
$('width').onchange = () => { // times in the log gain or lose a part
  const two = $('width').value === '2';
  edits().end = Math.min(horizon()[0], two ? 8 : 40);
  edits().width = two ? 2 : 1; result = null;
  $('end').value = horizon()[0];
  fill(undefined, $('log').value.replace(two ? /^(\s*)(\d+)(?=\s)/gm : /^(\s*)\(\s*(\d+)[^)]*\)/gm, two ? '$1($2, 0)' : '$1$2'));
};
$('end').onchange = () => { edits().end = Math.max(0, Math.min(width() === 2 ? 8 : 40, Math.floor(+$('end').value) || 0)); $('end').value = edits().end; save(); run(); };
$('pick').onchange = () => { location.hash = $('pick').value; };
addEventListener('hashchange', () => open(location.hash.slice(1), true));

const WORDS = {
  'Statements': [['input "x" : (key, value)', 'a collection you feed'], ['let x = …;', 'name a collection'], ['output "x" = …;', 'an answer to keep current'], ['loop { … }', 'repeat to a fixed point; read results with name::x'], ['region { … }', 'group statements, with no repetition'], ['var x : (k, v); set x = …;', 'the last round, or the last step outside loops'], ['func f<K> { … }, call f { … }', 'reuse a piece'], ['enum, struct, type', 'name shapes']],
  'Steps': [['map, filter, flatmap', 'one row at a time'], ['a + b, a - b', 'add or subtract counts'], ['join(b), join(b, step)', 'match equal keys'], ['a(k, v) * b(k, w) |- (k, w)', 'the same, as a rule; ?b tests for a match, !b for none'], ['min, collect', 'one answer per key'], ['distinct', 'one of each row'], ['count', 'each row x with its count n, as (x, n)'], ['reduce(step), reduce(limit n, step)', 'your own summary of a key’s values'], ['scale', 'turn (x, n) into n copies of x; then count for a sum']],
  'Inside a step': [['(a, b) add', 'also sub mul div rem min max; a neg'], ['(a, b) eq', 'also ne lt le gt ge; the result is 0 or 1'], ['(test, a, b) select', 'a if the test is not zero, otherwise b'], ['let p = … in …', 'name a value'], ['x.0', 'the first field of a tuple'], ['x inject Form, x match (…)', 'build an enum value, or take one apart']],
  'Lists': [['xs map (x -> …)', 'change each item'], ['(start, xs) fold ((acc, x) -> …)', 'combine the items'], ['xs fold_add, fold_min, fold_max', 'common folds'], ['(c, xs) cap_list', 'pair c with every item'], ['x enlist, (xs, ys) append, xs len', 'make, join, measure'], ['text split ",", text parse_int', 'read text']],
  'Time': [['lift', 'copy the time into the value'], ['delay(step)', 'move a row to a later time'], ['half_join(b, strict)', 'look up another input as of each row’s time']],
};
$('cols').innerHTML = Object.entries(WORDS).map(([h, ws]) => `<dl><h3>${h}</h3>${ws.map(([w, m]) => `<dt>${esc(w)}</dt><dd>${esc(m)}</dd>`).join('')}</dl>`).join('');

// --- Start: show the lesson, then fetch and start DDIR.
open(location.hash.slice(1));
fetch('ddir.wasm').then(async reply => {
  if (!reply.ok) throw Error(`ddir.wasm: ${reply.status}`);
  module = await WebAssembly.compile(await reply.arrayBuffer());
  startWorker(); run();
}).catch(e => { module = null; $('at').textContent = 'DDIR did not load. Try reloading the page. ' + e.message; });
}
