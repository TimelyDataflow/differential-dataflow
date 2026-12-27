loadLessons(path => get(path).then(reply => reply.text())).then(LESSONS => {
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
const most = () => width() === 2 ? 8 : 40;
// The last time to run to: the reader's choice, or the lesson's, or later if the log has later times.
function horizon() {
  if (lesson.free && edits().end !== undefined) return Array(width()).fill(edits().end);
  const times = lesson.still ? [] : [...$('log').value.matchAll(/^\s*(\d+|\([\d\s,]*\))/gm)].map(m => m[1].match(/\d+/g) ?? []);
  return Array.from({ length: width() }, (_, i) => Math.max(width() === lesson.width ? lesson.horizon[i] : 3, Math.min(most(), Math.max(0, ...times.map(t => t[i] ?? 0)))));
}
const names = () => lesson.axes ?? (lesson.free ? ['first', 'second'] : ['report', 'day']);

// --- DDIR, in a worker, so that a loop that never ends can be stopped.
let module, worker, waiting = new Map(), serial = 0;
function startWorker() {
  const code = `${runDDIR}\nlet m; onmessage = e => { if (e.data.module) m = e.data.module; else postMessage({ id: e.data.id, results: e.data.jobs.map(j => { try { return runDDIR(m, j); } catch (x) { return { error: x.message, where: 'program' }; } }) }); };`;
  worker = new Worker(URL.createObjectURL(new Blob([code], { type: 'text/javascript' })));
  worker.onmessage = e => { const w = waiting.get(e.data.id); waiting.delete(e.data.id); if (w) { clearTimeout(w.clock); w.done(e.data.results); } };
  worker.onerror = e => { $('out-at').textContent = 'DDIR could not start in this browser. ' + (e.message ?? ''); };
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
const TIMED = /(--.*)|("[^"]*")|(^\s*(?:\d+|\([\d\s,]*\)))/g;
// What an empty editor shows: something to type. The log's lines are for the program's own inputs.
const EXAMPLE = '-- An input, and an answer. The word list at the end of the page has more.\ninput visits : (int, int);\n\noutput total = visits | scale | count;';
const sample = s => s.is === 'int' ? '1' : s.is === 'float' ? '1.5' : s.is === 'list' ? s.of.is === 'int' ? '"Ada"' : `[${sample(s.of)}]` : s.is === 'tuple' ? `(${s.of.map(sample).join(', ')})` : '…';
function example(id) {
  if (id === 'program') return EXAMPLE;
  const inputs = result?.inputs.length ? result.inputs.map(i => [i.name, sample(i.is)]) : [['visits', '(1, 1)']];
  return inputs.map(([name, row]) => lesson.still ? `${name} ${row}` : `${width() === 2 ? '(0, 0)' : 0} ${name} + ${row}`).join('\n');
}
function paint(id, bad) {
  const words = id === 'log' && lesson.still ? /(--.*)|("[^"]*")|(^\s*\p{XID_Continue}+)/gu : id === 'log' ? TIMED : /(--.*)|("[^"]*"|(?<=(?<!\p{XID_Continue})output\s+)\p{XID_Continue}+)|(?<!\p{XID_Continue})(let|input|output|var|set|loop|region|func|call|enum|type|struct|in|match|inject)(?!\p{XID_Continue})|(?<=\|\s*)([a-z_]\w*)(?!\p{XID_Continue})/gu; // colored as text, an output's name; last, a step: the word after a |
  const text = $(id).value, pre = $(id).previousElementSibling;
  pre.className = text ? '' : 'example'; $(id).placeholder = example(id);
  pre.innerHTML = color(text || example(id), words, line => bad === line ? 'bad' : id === 'log' ? marks.get(line) : '');
  brackets();
}
// Mark the bracket beside the cursor and its partner, and, once typing stops, every bracket that has no partner.
function brackets() {
  for (const id of ['program', 'log']) {
    const text = $(id), copy = text.previousElementSibling, partner = new Map(), open = [], found = [];
    for (const old of copy.querySelectorAll('.pair, .stray')) old.replaceWith(old.textContent);
    copy.normalize();
    for (const { 0: c, index } of text.value.matchAll(/--.*|"[^"\n]*"?|[()[\]{}]/g)) {
      if ('([{'.includes(c)) open.push([c, index]);
      else if (')]}'.includes(c)) {
        if (open.length && open.at(-1)[0] === '([{'[')]}'.indexOf(c)]) { const [, from] = open.pop(); partner.set(from, index).set(index, from); }
        else partner.set(index);
      }
    }
    for (const [, index] of open) partner.set(index);
    const cursor = document.activeElement === text && text.selectionStart === text.selectionEnd ? text.selectionStart : -1;
    const here = [cursor - 1, cursor].find(i => partner.has(i)), nodes = document.createTreeWalker(copy, NodeFilter.SHOW_TEXT);
    for (let node, at = 0; (node = nodes.nextNode()); at += node.length) for (const [index, other] of partner) {
      if (index < at || index >= at + node.length || (other === undefined ? typing : index !== here && other !== here)) continue;
      const range = new Range(); range.setStart(node, index - at); range.setEnd(node, index - at + 1);
      found.push([range, other === undefined ? 'stray' : 'pair']);
    }
    for (const [range, name] of found) range.surroundContents(Object.assign(document.createElement('span'), { className: name }));
  }
}
for (const event of ['selectionchange', 'focusin', 'focusout']) document.addEventListener(event, brackets);
function color(text, words, mark) { // `mark` gives the class of a line, by its number from 1
  return text.split('\n').map((line, i) => {
    let html = '', at = 0;
    for (const m of line.matchAll(words)) { html += esc(line.slice(at, m.index)) + (m[1] ? `<i>${esc(m[1])}</i>` : m[2] ? `<u>${esc(m[2])}</u>` : m[3] ? `<b>${esc(m[3])}</b>` : `<em>${esc(m[4])}</em>`); at = m.index + m[0].length; }
    html += esc(line.slice(at));
    const when = mark(i + 1);
    return when ? `<span class="${when}">${html || ' '}</span>` : html;
  }).join('\n') + '\n';
}
function complain(where, line, text) {
  for (const id of ['program', 'log']) { paint(id, id === where ? line : 0); $(id + '-error').textContent = id === where ? (line ? `Line ${line}: ` : '') + text : ''; }
}

// --- Running, and showing the result.
// Half-typed text is usually wrong, so a good result shows at once, and a mistake waits for a rest.
let latest = 0, typing = 0, held; // `typing` is a timer, until the reader rests; `held` shows a mistake
function rest(after) { clearTimeout(typing); typing = setTimeout(() => { typing = 0; brackets(); held?.(); held = null; }, after); }
async function run() {
  if (!module) return;
  const mine = ++latest, [r] = await ask([job($('program').value, $('log').value)]);
  if (r.error && typing) await new Promise(done => { held = done; });
  if (mine !== latest) return;
  complain(r.error && r.where, r.line, r.error);
  if (r.error) { if (result) $('out-at').textContent = 'The output below is from before the mistake.'; else { clear(); } return; }
  result = r;
  tallest = new Map([...r.inputs.map(o => [o, r.fed]), ...r.outputs.map(o => [o, r.changes])].map(([o, changes]) => [o, Math.max(...points().map(p => rowsAt(changes, o.name, p).length))]));
  draw();
}
function clear() { for (const e of [$('in-at'), $('in'), $('out-at'), $('out'), $('out-log').firstChild]) e.innerHTML = ''; }
function soon() { clearTimeout(timer); timer = setTimeout(run, 350); }

const dots = list => { // one dot per change, or a number when there are many
  const add = list.filter(c => c.diff > 0).length, del = list.length - add;
  const some = (n, cls) => n > 6 ? `<em>${n}</em><i class="${cls}"></i>` : `<i class="${cls}"></i>`.repeat(n);
  return `<div>${some(add, '')}${some(del, 'del')}</div>`;
};
function draw() {
  const [rows, cols] = width() === 2 ? horizon() : [0, horizon()[0]], two = width() === 2, [down, across] = names();
  $('play').hidden = cols < 12;
  if (lesson.free) $('end').value = cols; // the log may have made it later
  point = Array.from({ length: width() }, (_, i) => Math.min(point[i] ?? 0, horizon()[i]));
  let html = two ? `<span></span>${Array.from({ length: cols + 1 }, (_, c) => `<span class="top">${esc(across)} ${c}</span>`).join('')}` : '';
  for (let r = 0; r <= rows; r++) {
    if (two) html += `<span>${esc(down)} ${r}</span>`;
    for (let c = 0; c <= cols; c++) {
      const p = two ? [r, c] : [c], at = x => same(x.time, p), fed = result.fed.filter(at), out = result.changes.filter(at);
      html += `<button class="t${p.every((x, i) => x <= point[i]) ? ' in' : ''}" data-p="${p}" aria-pressed="${same(p, point)}" aria-label="Time ${p.join(', ')}: ${fed.length} input changes, ${out.length} output changes">${two ? `(${p.join(', ')})` : c}${dots(fed)}${dots(out)}</button>`;
    }
  }
  const focus = document.activeElement?.dataset?.p, grid = $('cells');
  grid.style.gridTemplateColumns = (two ? 'max-content ' : '') + `repeat(${cols + 1},minmax(${two ? 58 : 44}px,1fr))`;
  grid.innerHTML = html;
  if (focus) grid.querySelector(`[data-p="${focus}"]`)?.focus({ preventScroll: true });
  const mark = time => same(time, point) ? 'now' : time.some((t, i) => t > point[i]) ? 'later' : '';
  marks = new Map(lesson.still ? [] : result.fed.map(f => [f.line, mark(f.time)]));
  paint('log');
  // The changes to the output, written as the log of the input is.
  const place = c => [...c.time, result.outputs.findIndex(o => o.name === c.name), Math.sign(c.diff)], wide = Math.max(...result.outputs.map(o => o.name.length));
  const log = [...result.changes].sort((x, y) => order(place(x), place(y)) || order(x.row.sort, y.row.sort)), out = $('out-log');
  out.firstChild.innerHTML = color(log.map(c => `${two ? `(${c.time.join(', ')})` : c.time[0]} ${c.name.padEnd(wide)} ${c.diff > 0 ? '+' : '-'} ${Math.abs(c.diff) === 1 ? '' : `${Math.abs(c.diff)} * `}${c.row.text}`).join('\n'), TIMED, line => log[line - 1] && mark(log[line - 1].time));
  const now = out.querySelector('.now');
  if (now) out.scrollTop = now.offsetTop - out.clientHeight / 3;
  $('beyond').textContent = result.beyond ? `${result.beyond} ${result.beyond === 1 ? 'row' : 'rows'} in the log ${result.beyond === 1 ? 'comes' : 'come'} after the last time here, so DDIR did not get ${result.beyond === 1 ? 'it' : 'them'}.` : '';
  const when = two ? `${down} ${point[0]}, ${across} ${point[1]}` : `time ${point[0]}`;
  $('in-at').textContent = `Input at ${when}`;
  $('out-at').textContent = lesson.still ? 'Output rows' : `Output at ${when}`;
  $('in').innerHTML = tables(result.inputs, result.fed) || '<p>This program has no input yet.</p>';
  $('out').innerHTML = tables(result.outputs, result.changes) || '<p>This program has no output yet.</p>';
}
const points = () => horizon().slice(0, width()).reduce((ps, end) => ps.flatMap(p => Array.from({ length: end + 1 }, (_, t) => [...p, t])), [[]]);
let tallest; // the most rows each collection has at any time: tables keep this height, so that Time below them stays put
function tables(collections, changes) { // the rows of each collection at the chosen time
  return collections.map(o => {
    const list = rowsAt(changes, o.name, point);
    const head = `<div class="out"><h3>${esc(o.name)} <code>: ${esc(o.shape)}</code></h3>`;
    if (lesson.view === 'cells' && o.shape === '((int, int), ())') {
      const on = new Set(list.map(r => r.row.sort.join()));
      return head + `<div class="board" role="img" aria-label="${on.size} live cells">${Array.from({ length: 144 }, (_, i) => { const x = i % 12, y = (i - x) / 12; return `<i class="${on.has(`${x},${y}`) ? 'on' : x < 8 && y < 8 ? 'home' : ''}"></i>`; }).join('')}</div><p class="small" style="margin-top:6px">The shaded part is 8 by 8, with (0, 0) at the upper left.</p></div>`;
    }
    return head + `<ul style="min-height:calc(${Math.min(tallest.get(o), 40)} * var(--row))">${list.slice(0, 40).map(r => `<li><span>${esc(r.row.text)}</span><span>${r.weight === 1 ? '' : `count ${r.weight}`}</span></li>`).join('') || '<li><span class="small">No rows</span><span></span></li>'}</ul>${list.length > 40 ? `<p class="small">${list.length - 40} more rows</p>` : ''}</div>`;
  }).join('');
}

// --- Checking a task: DDIR runs a solution beside the reader's program and subtracts the two, on
// two logs. Nothing should be left at any time.
function explain({ changes, mistakes }) { // the first mistake, and a missing row before an extra one
  const [first] = mistakes.sort((x, y) => { const i = x.time.findIndex((t, i) => t !== y.time[i]); return i < 0 ? x.diff - y.diff : x.time[i] - y.time[i]; });
  if (!first) return;
  const { name, time, row: { text } } = first, count = list => rowsAt(list, name, time).find(r => r.row.text === text)?.weight ?? 0;
  const mine = count(changes), right = mine - count(mistakes);
  const late = time.some((t, i) => t > horizon()[i]) ? 'when we let it run on after the last time here, ' : '';
  const when = late || !lesson.still ? `${late ? `Right so far, but ${late}at` : 'At'} time ${width() === 2 ? `(${time.join(', ')})` : time[0]}, ` : '';
  if (!right) return `${when}“${name}” has a row it should not have: ${text}.`;
  return `${when}“${name}” should have ${text}${right === 1 ? '' : ` with count ${right}`}. ${mine ? `Yours has it with count ${mine}.` : 'Yours does not.'}`;
}
const problem = r => r.error ?? explain(r) ?? (r.endless ? 'The rows are right so far, but your program did not finish. We stopped the input and let it run for 100 more times, and it was still busy.' : undefined);
async function check() {
  const l = lesson, program = $('program').value, say = (good, html) => { if (l === lesson) { $('verdict').className = good ? 'good' : ''; $('verdict').innerHTML = html; } };
  say(false, 'Checking…');
  const tries = checks(l, program, $('log').value);
  const results = await ask(tries.map(t => ({ ...job(t.program, t.log), answer: t.answer })));
  if (['program', 'log'].includes(results[0].where)) return say(false, results[0].where === 'log' && l.taskLog ? `This does not work with the log for this task: ${esc(results[0].error)}` : esc(`The ${results[0].where} has a mistake. ${results[0].line ? `Line ${results[0].line}: ` : ''}${results[0].error}`));
  const fault = results.find(r => r.where === 'page');
  if (fault) return say(false, `The page could not check this, and your program may be fine. Try reloading the page. The problem was: ${esc(fault.error)}`);
  for (const [i, r] of results.entries()) {
    const wrong = problem(r);
    if (wrong && !i && l.solutionLog && l.solution && !results.slice(1).some(problem)) return say(false, `Your program is right. Now change the ${l.still ? 'rows' : 'log'} as the task asks. ${esc(wrong)}`);
    if (wrong) return say(false, i || l.taskLog ? `${i ? 'It works on the rows above, but not on these. ' : 'We ran it on this log. '}${esc(wrong)}<pre>${esc(tries[i].log)}</pre>` : esc(wrong));
  }
  if (!saved.done.includes(l.id)) saved.done.push(l.id);
  save(); list();
  say(true, `That is right.${l.extra ? ' We also tried it on other rows.' : ''}`);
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
  $('use-log').hidden = !lesson.taskLog; $('free').hidden = !lesson.free;
  $('check').textContent = !lesson.solutionLog ? 'Check my program' : lesson.solution ? 'Check my work' : 'Check my log';
  $('log-title').textContent = lesson.still ? 'Input rows' : 'Log of input changes'; $('time').hidden = $('in-box').hidden = $('out-log-box').hidden = !!lesson.still;
  if (lesson.free) { $('width').value = width(); $('end').value = horizon()[0]; }
  for (const [a, l, arrow] of [['back', LESSONS[i - 1], '← '], ['next', LESSONS[i + 1], '']]) { $(a).hidden = !l; if (l) { $(a).href = '#' + l.id; $(a).textContent = arrow + l.title + (arrow ? '' : ' →'); } }
  list(); complain(); $('cells').innerHTML = '';
  if (module) clear();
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
$('reset-all').onclick = () => {
  if (!confirm(`Drop your programs and logs in every lesson? The checkmarks stay, and so does “${LESSONS.find(l => l.free).title}”.`)) return;
  for (const l of LESSONS) if (!l.free) delete saved.edits[l.id];
  save(); open(lesson.id);
};
$('play').onclick = () => {
  if (playing) return stop();
  if (!result) return;
  if (point[0] >= horizon()[0]) point = [0];
  $('play').textContent = 'Stop';
  playing = setInterval(() => { if (point[0] >= horizon()[0]) return stop(); point = [point[0] + 1]; draw(); }, 300);
};
for (const id of ['program', 'log']) $(id).addEventListener('input', () => { Object.assign(edits(), { [id]: $(id).value }); save(); marks = new Map(); rest(1500); complain(); soon(); });
// Leaving an editor is a rest too, after a moment, so that a button being pressed does not move.
document.addEventListener('focusout', () => { if (typing) rest(300); });
$('cells').addEventListener('click', e => { const b = e.target.closest('button'); if (b) { stop(); point = b.dataset.p.split(',').map(Number); draw(); } });
$('width').onchange = () => { // times in the log gain or lose a part
  const two = $('width').value === '2';
  edits().end = Math.min(horizon()[0], two ? 8 : 40);
  edits().width = two ? 2 : 1; result = null;
  $('end').value = horizon()[0];
  fill(undefined, $('log').value.replace(two ? /^(\s*)(\d+)(?=\s)/gm : /^(\s*)\(\s*(\d+)[^)]*\)/gm, two ? '$1($2, 0)' : '$1$2'));
};
$('end').onchange = () => { edits().end = Math.max(0, Math.min(most(), Math.floor(+$('end').value) || 0)); $('end').value = edits().end; save(); run(); };
$('pick').onchange = () => { location.hash = $('pick').value; };
addEventListener('hashchange', () => open(location.hash.slice(1), true));

const WORDS = {
  'Statements': [['input x : (key, value);', 'a collection you feed'], ['let x = …;', 'name a collection'], ['output x = …;', 'an answer to keep current'], ['loop { … }', 'repeat to a fixed point; read results with name::x'], ['region { … }', 'group statements, with no repetition'], ['var x : (k, v); set x = …;', 'the last round, or the last step outside loops'], ['func f<K> { … }, call f { … }', 'reuse a piece'], ['enum, struct, type', 'name shapes']],
  'Steps': [['map, filter, flatmap', 'one row at a time'], ['a + b, a - b', 'add or subtract counts'], ['join(b), join(b, step)', 'match equal keys'], ['a(k, v) * b(k, w) |- (k, w)', 'the same, as a rule; ?b tests for a match, !b for none'], ['min, collect', 'one answer per key'], ['distinct', 'one of each row'], ['count', 'each row x with its count n, as (x, n)'], ['reduce(step), reduce(limit n, step)', 'your own summary of a key’s values'], ['scale', 'turn (x, n) into n copies of x; then count for a sum']],
  'Inside a step': [['(a, b) add', 'also sub mul div rem min max; a neg'], ['(a, b) eq', 'also ne lt le gt ge; the result is 0 or 1'], ['(test, a, b) select', 'a if the test is not zero, otherwise b'], ['let p = … in …', 'name a value'], ['x.0', 'the first field of a tuple'], ['x inject Form, x match (…)', 'build an enum value, or take one apart']],
  'Lists': [['xs map (x -> …)', 'change each item'], ['(start, xs) fold ((acc, x) -> …)', 'combine the items'], ['xs fold_add, fold_min, fold_max', 'common folds'], ['(c, xs) cap_list', 'pair c with every item'], ['x enlist, (xs, ys) append, xs len', 'make, join, measure'], ['text split ",", text parse_int', 'read text']],
  'Time': [['lift', 'copy the time into the value'], ['delay(step)', 'move a row to a later time'], ['half_join(b, strict)', 'look up another input as of each row’s time']],
};
$('cols').innerHTML = Object.entries(WORDS).map(([h, ws]) => `<dl><h3>${h}</h3>${ws.map(([w, m]) => `<dt>${esc(w)}</dt><dd>${esc(m)}</dd>`).join('')}</dl>`).join('');

// --- Start: show the lesson, then fetch and start DDIR.
open(location.hash.slice(1));
get('ddir.wasm').then(async reply => {
  module = await WebAssembly.compile(await reply.arrayBuffer());
  startWorker(); run();
}).catch(e => { module = null; $('out-at').textContent = 'DDIR did not load. Try reloading the page. ' + e.message; });
}).catch(e => { document.getElementById('text').textContent = 'The lessons did not load. ' + e.message; });
