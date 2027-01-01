(async () => {
const $ = id => document.getElementById(id);

// --- Projects: programs with their bindings, a log of inputs, and how to show them. This is what we
// keep in the browser, and what one would share.
// {programs: [{name, text, bindings}], log, window: [wide, high], rate, views: {collection: 'picture' | 'rows' | 'hidden'}}
const [samples, hostText] = await Promise.all([read('projects/projects.json').then(JSON.parse), read('host.ddp')]);
const HOST = { name: 'host', text: hostText, bindings: {} };
const KEY = 'ddir-playground-3'; // raise the number when projects saved before a change would no longer run
let saved = { open: 'glider', projects: {} };
const save = () => { try { localStorage.setItem(KEY, JSON.stringify(saved)); } catch {} };
async function fetchProject(id) {
  const { programs, bindings, hidden, window, rate } = samples[id];
  const [log, ...texts] = await Promise.all([`${id}/inputs.log`, ...programs].map(f => read(`projects/${f}`)));
  const named = programs.map((file, i) => { const name = file.match(/([^/]+)\.ddp$/)[1]; return { name, text: texts[i], bindings: bindings[name] ?? {} }; });
  return { programs: named, log, window, rate, views: Object.fromEntries(hidden.map(name => [name, 'hidden'])) };
}
let project, style;

// --- DDIR, in a worker, so that a loop that never ends can be stopped. Stopping it loses every run.
const module = await get('../ddir.wasm').then(async reply => WebAssembly.compile(await reply.arrayBuffer()));
const names = namesOf(connect(module, await WebAssembly.instantiate(module, {}))); // what DDIR takes for a name
try {
  const current = localStorage.getItem(KEY);
  const s = JSON.parse(current ?? localStorage.getItem('ddir-playground-2'));
  if (!current && s?.projects) for (const project of Object.values(s.projects)) {
    for (const p of project.programs) p.text = upgradeFeeds(p.text, names, p.bindings);
  }
  if (s?.projects && samples[s.open]) saved = s;
} catch {}
let worker, waiting = new Map(), serial = 0;
function startWorker() {
  const serve = `const runs = new Map(); let ddir;
    onmessage = ({ data: { module, id, op, run, programs, events, to } }) => {
      if (module) { ddir = module; return; }
      try {
        let value;
        if (op === 'open') { const s = new Session(ddir, programs); runs.set(run, s); value = s.collections; }
        if (op === 'more') value = runs.get(run).more(events, to);
        if (op === 'close') runs.delete(run);
        postMessage({ id, value });
      } catch (e) { postMessage({ id, error: { program: e.program, line: e.line, message: e.message } }); }
    };`;
  worker = new Worker(URL.createObjectURL(new Blob([`${WORKER}\n${serve}`], { type: 'text/javascript' })));
  worker.onmessage = ({ data }) => { const w = waiting.get(data.id); waiting.delete(data.id); if (w) { clearTimeout(w.clock); if (data.error) w.fail(data.error); else w.done(data.value); } };
  worker.onerror = e => { $('step').textContent = 'DDIR could not start. ' + (e.message ?? ''); };
  worker.postMessage({ module });
}
function ask(message) {
  return new Promise((done, fail) => {
    const id = ++serial;
    const clock = setTimeout(() => {
      worker.terminate();
      const all = [...waiting.values()]; waiting = new Map(); startWorker();
      if (live) live.lost = true;
      for (const w of all) { clearTimeout(w.clock); w.fail({ message: 'Stopped after 5 seconds. A loop here may never settle.' }); }
    }, 5000);
    waiting.set(id, { done, fail, clock });
    worker.postMessage({ id, ...message });
  });
}
startWorker();

// One running copy of some programs, and every change it has made, by collection and then by step.
class Run {
  constructor(programs) { this.id = ++serial; this.programs = programs; this.history = new Map(); this.work = []; this.notes = []; this.asked = this.done = -1; }
  async open() { this.collections = await ask({ op: 'open', run: this.id, programs: this.programs }); for (const c of this.collections) this.history.set(c.name, { steps: new Map(), most: 0 }); }
  // Run on to a step. Everything fed at the steps on the way must be known by now.
  extend(to) {
    if (to <= this.asked) return this.last;
    const events = [...inputs.events.filter(e => e.t > this.asked && e.t <= to), ...tapeEvents(tape, this.asked, to)];
    this.asked = to;
    return this.last = ask({ op: 'more', run: this.id, events, to }).then(({ changes, notes }) => {
      for (const c of changes) {
        const h = this.history.get(c.name);
        if (!h.steps.has(c.t)) h.steps.set(c.t, []);
        h.steps.get(c.t).push(c);
        h.most = Math.max(h.most, Math.abs(c.sort[2] ?? 0));
        if (c.name.includes('::') && !c.name.startsWith('host::')) this.work[c.t] = (this.work[c.t] ?? 0) + 1;
      }
      this.notes.push(...notes);
      this.done = to;
    });
  }
  close() { ask({ op: 'close', run: this.id }).catch(() => {}); }
}

// --- The run on show, and the next one. A change to a program, or to what was fed at a step that is
// done, starts a new run from the first step. It replaces the old one once it reaches the step on
// show, so a program with a mistake leaves the last one that worked in place.
let live = null, next = null, building = false, stale = false, broken = null;
let at = 0, end = 0; // the step on show, and the last one reached
const textOf = programs => JSON.stringify(programs);
const BATCH = 25; // how many steps to ask for at once, so that no request is long
async function build() {
  stale = true;
  if (building) return;
  building = true;
  while (stale) {
    stale = false;
    const current = structuredClone([HOST, ...project.programs]), good = live?.programs, mine = project;
    const programs = textOf(current) !== broken ? current : good;
    if (!programs) break;
    next = new Run(programs);
    try {
      await next.open();
      while (next.done < at && mine === project) { await next.extend(Math.min(next.asked + BATCH, at)); show(); }
      if (mine !== project) { next.close(); continue; }
      live?.close(); live = next;
      if (programs === current) { broken = null; complain(null); }
      // Replaying the same programs keeps the panes, including focus and uncommitted edits.
      shown.clear();
      if (!good || textOf(good) !== textOf(programs)) describe();
      show();
    } catch (e) {
      next.close();
      if (mine !== project) continue;
      if (programs === good) { stop(); complain(e); break; }
      broken = textOf(current); complain(e);
      if (live?.lost) stale = true;
    }
  }
  next = null; building = false;
  fill();
}
// Bring the run back to the last step reached, for scrubbing, unless there is something newer to do.
async function fill() {
  const run = live;
  try { while (run && run === live && !run.lost && !building && run.asked < end) { await run.extend(Math.min(run.asked + BATCH, end)); show(); } }
  catch (e) { if (run === live) { run.lost = true; stop(); complain(e); } }
}

// --- Inputs. The log is text, which the reader can edit.
let inputs = { events: [], notes: [] };
function logged() { inputs = readLog(names, project.log); }

// What the browser observes goes on a tape, one reading for each step, so that a new run sees it
// again. Playing past the end records. Going over old steps replays them, but a button held down
// adds to the step on show, so that one can also reach into the past.
let tape = [], moves = [], press = 0; // moves: what the mouse did with a button down since the last reading
const senses = { square: null, held: [], shift: 0, keys: new Set() }; // square: where the mouse is, on the board or off it
const inside = ([x, y]) => x >= 0 && y >= 0 && x < project.window[0] && y < project.window[1];
// An HTML interaction consumes one step. Inserting it into the past keeps the remaining
// recording. Replaying those actions may give different results in the changed program.
const views = new Map();
const reads = name => live.programs.some(p => sources(names, p).some(([, from]) => from === 'host::' + name));
function htmlEvent(event) {
  if (!live || live.lost) return;
  const past = at < end;
  // Merely crossing a pane or resizing it must not edit the recording being replayed.
  if (past && (event.pointer || event.bounds)) return;

  // step() may have submitted the next reading without displaying it yet. Append after
  // that reading. Only an edit in the past can shift steps already sent to the worker.
  const pos = past ? at + 1 : tape.length;
  const last = tape[pos - 1].html;
  if (event.bounds && !event.pointer) {
    if (String(event.bounds) === String(last?.bounds)) return;
    if (pos === 1 && !last) {
      tape[0].html = {bounds:event.bounds, pointer:[-1,-1]};
      build();
      return;
    }
  }
  if (past || samples[saved.open].interactive) stop();
  revision++;
  const html = {bounds:last?.bounds, pointer:last?.pointer ?? [-1,-1], ...event};
  tape.splice(pos, 0, {mouse:null, buttons:[], keys:[], motion:[], html});
  at = pos;
  end = tape.length - 1;
  if (past) build(); else fill();
}
function observe(t) {
  const { square, held, shift, keys } = senses;
  if (square) for (const button of held) if (!moves.some(m => m.button === button)) moves.push({ button, shift, from: square, to: square, press });
  const now = { mouse: square && inside(square) ? square : null, buttons: held, keys: [...keys], motion: moves };
  moves = [];
  const last = tape[t-1]?.html;
  if (last) now.html = {bounds:last.bounds, pointer:last.pointer, focus:last.focus};
  if (t === tape.length) tape.push(now);
  else if (now.motion.length) { tape[t] = { ...now, html:tape[t].html, motion: [...tape[t].motion, ...now.motion] }; build(); }
}
function undo() { // take the last press off the tape
  const last = tape.reduce((most, r) => r.motion.reduce((a, m) => Math.max(a, m.press), most), 0);
  if (!last) return;
  tape = tape.map(r => { const motion = r.motion.filter(m => m.press !== last); return motion.length === r.motion.length ? r : { ...r, motion, buttons: motion.length ? r.buttons : [] }; });
  build();
}

// --- Time.
let playing = false;
async function step() { // go on to the next step, running it if it is new
  if (!live || live.lost) return false;
  const run = live, to = at + 1, mine = revision;
  observe(to);
  try { await run.extend(to); } catch (e) { if (run === live) { run.lost = true; stop(); complain(e); } return false; }
  if (mine !== revision) return false; // another action moved the cursor while we waited
  moveTo(to);
  return true;
}
let stepping = false;
async function play() {
  if (playing) return stop();
  if (samples[saved.open].interactive && at === end && end) go(0);
  playing = true; $('play').textContent = 'Pause';
  if (stepping) return; // the loop below has not yet seen that it was stopped
  stepping = true;
  for (let due = performance.now(); playing;) {
    if (samples[saved.open].interactive && at >= end) { stop(); break; }
    due = Math.max(due + 1000 / project.rate, performance.now());
    if (!document.hidden && live && !live.lost) await step(); // nobody is watching a hidden page
    await new Promise(done => setTimeout(done, Math.max(0, due - performance.now())));
  }
  stepping = false;
}
function stop() { playing = false; $('play').textContent = 'Play'; }
function go(t) { revision++; moveTo(Math.max(0, Math.min(t, end))); }
function moveTo(t) {
  const resume = at < end && t === end;
  at = t;
  end = Math.max(end, t);
  // Resizes in the past were ignored. Only a change from the last recorded size adds a step.
  if (resume) for (const view of views.values()) view.measure?.();
  show();
}
let revision = 0; // invalidate a pending step when another action moves the cursor
function rewind() {
  revision++;
  at = end = 0; tape = []; moves = []; observe(0);
  // A fresh HTML pane reports its initial dimensions for the new recording.
  if (views.size) describe();
  build();
}

// --- The rows of each collection at the step on show, moved from step to step by its changes.
let shown = new Map(); // collection -> {t, rows: text -> {row, n}}
function rowsNow(name) {
  const to = Math.min(at, live.done), { steps } = live.history.get(name);
  const view = scenes.get(name) ?? views.get(name); // a scene or HTML view looks at the rows that moved, and no others
  if (!shown.has(name)) { shown.set(name, { t: -1, rows: new Map() }); view?.recount(); }
  const s = shown.get(name), add = (t, sign) => {
    for (const c of steps.get(t) ?? []) {
      view?.moved.add(c.text);
      const r = s.rows.get(c.text) ?? { row: c, n: 0 };
      r.n += sign * c.diff;
      if (r.n) s.rows.set(c.text, r); else s.rows.delete(c.text);
    }
  };
  while (s.t < to) add(++s.t, 1);
  while (s.t > to) add(s.t--, -1);
  return s.rows;
}

// --- Scenes, which scene.js draws. Each outlives its canvas and the run, so that a new run sends only what differs.
const scenes = new Map(); // collection -> Scene
let gpu; // undefined until there is a scene to draw, and null if the browser cannot
function findGpu() {
  gpu = openGpu(() => { gpu = null; dropScenes(); if (live) { describe(); show(); } }).then(found => { gpu = found; if (live) { describe(); show(); } });
}
function dropScenes(keep = () => false) { for (const [name, scene] of scenes) if (!keep(name)) { scene.close(); scenes.delete(name); } }
function drawScene(canvas, name) { // returns what to say of it
  if (!scenes.has(name)) { scenes.set(name, new Scene(gpu)); shown.delete(name); }
  const scene = scenes.get(name), [triangles, instances] = scene.update(rowsNow(name));
  const [width, height] = fit(canvas.clientWidth * devicePixelRatio, project.window, gpu.device.limits.maxTextureDimension2D);
  if (canvas.width !== width || canvas.height !== height) { canvas.width = width; canvas.height = height; }
  scene.draw(canvas);
  return [scene.cameras.size === 1 ? `triangles drawn: ${scene.triangles.toLocaleString()}` : `A scene needs one camera, and this has ${scene.cameras.size}`,
    `sent ${triangles.toLocaleString()} bytes of triangles, ${instances.toLocaleString()} of instances`];
}

// --- Pictures. A square is one pixel of a small image, enlarged.
const isInt = s => s.is === 'int', isPair = s => s.is === 'tuple' && s.of.length === 2;
function kindOf({ is }) { // how a collection can be drawn, if it can
  if (isHtml(is)) return 'html';
  if (isScene(is)) return gpu === null ? undefined : 'scene';
  if (!isPair(is) || !isPair(is.of[0]) || !is.of[0].of.every(isInt)) return;
  const v = is.of[1];
  return isInt(v) ? 'heat' : v.is !== 'tuple' ? undefined : !v.of.length ? 'cells' : v.of.length === 3 && v.of.every(isInt) ? 'light' : undefined;
}
const probe = document.body.appendChild(Object.assign(document.createElement('i'), { hidden: true }));
const paint = name => { probe.style.color = `var(--${name})`; return getComputedStyle(probe).color.match(/[\d.]+/g).slice(0, 3).map(Number); };
let colors;
function recolor() { colors = Object.fromEntries(['sheet', 'green', 'orange'].map(c => [c, paint(c)])); if (live) show(); }
matchMedia('(prefers-color-scheme: dark)').addEventListener('change', recolor);
const small = document.createElement('canvas');
function draw(canvas, kind, name) {
  const [wide, high] = project.window, size = Math.max(1, Math.floor(canvas.clientWidth * devicePixelRatio / wide));
  if (canvas.width !== wide * size || canvas.height !== high * size) { canvas.width = wide * size; canvas.height = high * size; }
  const sums = new Float64Array(wide * high * 3); let outside = 0;
  for (const { row: { sort: [x, y, ...v] }, n } of rowsNow(name).values()) {
    if (x < 0 || y < 0 || x >= wide || y >= high) { outside++; continue; }
    const i = 3 * (y * wide + x);
    if (kind === 'light') for (let c = 0; c < 3; c++) sums[i + c] += n * v[c];
    else sums[i] += kind === 'heat' ? n * v[0] : n;
  }
  const image = new ImageData(wide, high), most = kind === 'heat' ? live.history.get(name).most || 1 : 1, { sheet, green, orange } = colors;
  for (let i = 0; i < sums.length; i += 3) {
    const s = sums[i], p = i / 3 * 4, share = Math.min(1, Math.abs(s) / most), ink = (kind === 'heat') === s > 0 ? orange : green;
    for (let c = 0; c < 3; c++) image.data[p + c] = kind === 'light' ? sums[i + c] : sheet[c] + (ink[c] - sheet[c]) * share;
    image.data[p + 3] = 255;
  }
  small.width = wide; small.height = high; small.getContext('2d').putImageData(image, 0, 0);
  const g = canvas.getContext('2d');
  g.imageSmoothingEnabled = false; g.drawImage(small, 0, 0, canvas.width, canvas.height);
  if (kind !== 'light' && size >= 6) {
    g.fillStyle = getComputedStyle(canvas).borderTopColor;
    for (let x = 1; x < wide; x++) g.fillRect(x * size, 0, 1, canvas.height);
    for (let y = 1; y < high; y++) g.fillRect(0, y * size, canvas.width, 1);
  }
  return outside;
}

// --- Showing the step.
let queued = false;
function show() { if (!queued) { queued = true; requestAnimationFrame(() => { queued = false; if (live) render(); }); } }
function render() {
  $('step').textContent = live.done < at && !next ? `Running step ${at}…` : next && next.done < at - BATCH ? `Rerunning: ${Math.max(0, next.done)} of ${at}` : `Step ${at} of ${end}`;
  $('play').disabled = !!samples[saved.open].interactive && !end;
  $('time').max = Math.max(end, 1); $('time').value = at;
  track();
  for (const pane of $('panes').children) {
    const { name, kind, view } = pane.dataset, [left, right] = pane.querySelector('.foot').children;
    if (view === 'picture' && kind === 'html') {
      if (!views.has(name)) {
        views.set(name, new HtmlView(pane.querySelector('.html'), style, htmlEvent, reads));
        shown.delete(name);
      }
      try { views.get(name).update(rowsNow(name)); left.textContent = ''; }
      catch (e) { left.textContent = e.message; }
    } else if (view === 'picture' && kind === 'scene') {
      if (gpu?.device) [left.textContent, right.textContent] = drawScene(pane.querySelector('canvas'), name);
    } else if (view === 'picture') {
      const outside = draw(pane.querySelector('canvas'), kind, name), most = live.history.get(name).most;
      left.textContent = under?.name === name ? whatIsAt(name, under.square) : '';
      right.innerHTML = `${outside ? `${outside} outside ` : ''}${kind === 'heat' ? `0<i class="scale"></i>${most}` : ''}`;
    } else {
      const rows = [...rowsNow(name).values()].sort((a, b) => order(a.row.sort, b.row.sort)), fresh = new Set((live.history.get(name).steps.get(at) ?? []).filter(c => c.diff > 0).map(c => c.text));
      pane.querySelector('ul').innerHTML = rows.slice(0, 300).map(({ row, n }) => `<li${fresh.has(row.text) ? ' class="new"' : ''}><span>${esc(row.text)}</span><span class="soft">${n === 1 ? '' : `count ${n}`}</span></li>`).join('');
      left.textContent = `${rows.length} ${rows.length === 1 ? 'row' : 'rows'}${rows.length > 300 ? ', the first 300 here' : ''}`;
    }
  }
}
function whatIsAt(name, [x, y]) {
  const rows = [...rowsNow(name).values()].filter(({ row: { sort } }) => sort[0] === x && sort[1] === y);
  return `(${x}, ${y})${rows.length ? ': ' + rows.map(({ row, n }) => (n === 1 ? '' : `${n} * `) + row.text).join('  ') : ''}`;
}
// The line of steps: how many rows the programs changed at each, and where a button was down.
function track() {
  const c = $('track').firstChild, w = c.width = c.clientWidth * devicePixelRatio, h = c.height = c.clientHeight * devicePixelRatio, g = c.getContext('2d');
  const most = live.work.slice(1).reduce((a, b) => Math.max(a, b ?? 0), 1), pad = 8 * devicePixelRatio, last = Math.max(end, 1), x = t => pad + t / last * (w - 2 * pad), bar = Math.max(1, (w - 2 * pad) / last - 1);
  const ink = (name, alpha) => { g.fillStyle = `rgb(${colors[name]} / ${alpha})`.replaceAll(',', ' '); };
  for (let t = 0; t <= end; t++) { const tall = Math.min(1, (live.work[t] ?? 0) / most) * h * .75; ink('green', t <= at ? .6 : .25); g.fillRect(x(t) - bar / 2, h - tall, bar, tall); }
  ink('orange', 1);
  for (let t = 0; t <= end; t++) if (tape[t]?.motion.length || tape[t]?.html?.key) g.fillRect(x(t) - 2 * devicePixelRatio, 0, 4 * devicePixelRatio, 5 * devicePixelRatio);
  ink('green', 1); g.fillRect(x(at) - devicePixelRatio, 0, 2 * devicePixelRatio, h);
}

// --- What there is to see, which changes only with the programs.
const viewOf = c => project.views[c.name] ?? (c.input || c.program === 'host' ? 'hidden' : 'picture');
function closeViews() {
  for (const view of views.values()) view.close();
  views.clear();
}
function expand(on) {
  $('work').classList.toggle('expanded', on);
  $('expand').textContent = on ? 'Show code' : 'Expand';
  tabs();
}
$('expand').onclick = () => expand(!$('work').classList.contains('expanded'));
function describe() {
  closeViews();
  const all = live.collections, seen = all.filter(c => viewOf(c) !== 'hidden');
  const html = seen.some(c => isHtml(c.is) && viewOf(c) === 'picture');
  $('expand').hidden = !html;
  $('instructions').hidden = !html || !samples[saved.open].interactive;
  $('wide').parentElement.hidden = $('undo').hidden = html && !seen.some(c => ['cells','heat','light','scene'].includes(kindOf(c)));
  if (!html) expand(false);
  dropScenes(name => all.some(c => c.name === name && isScene(c.is)));
  if (gpu === undefined && seen.some(c => isScene(c.is))) findGpu();
  $('panes').innerHTML = seen.map(c => {
    const kind = kindOf(c), view = kind ? viewOf(c) : 'rows', cut = c.name.length - c.name.split(/::|\./).pop().length;
    return `<div class="pane" data-name="${c.name}" data-kind="${isScene(c.is) ? 'scene' : kind ?? ''}" data-view="${view}"><div class="top"><h2><button data-open="${c.program}" title="Show the program">${c.name.slice(0, cut)}</button>${c.name.slice(cut)}</h2><code title="${esc(c.shape)}">${esc(c.shape)}</code>
      ${kind ? `<button class="plain" data-to="${view === 'rows' ? 'picture' : 'rows'}">${view === 'rows' ? 'Picture' : 'Rows'}</button>` : ''}<button class="plain" data-to="hidden" aria-label="Hide ${c.name}">Hide</button></div>
      ${view === 'picture' ? kind === 'html' ? '<div class="html"></div>' : `<canvas style="aspect-ratio:${project.window.join('/')}" role="img" aria-label="${c.name} as a picture"></canvas>` : '<ul></ul>'}<div class="foot"><span></span><span>${!kind && isScene(c.is) ? 'WebGPU is not available, so here are the rows of the scene' : ''}</span></div></div>`;
  }).join('');
  const rest = all.filter(c => !seen.includes(c) && !c.name.startsWith('host.')); // the host's outputs are its inputs
  $('more').innerHTML = rest.length ? `Also show ${rest.map(c => `<button class="plain" data-name="${c.name}">${c.name}</button>`).join(' ')}` : '';
  about(); noted();
}
$('panes').onclick = e => { const { to, open: from } = e.target.dataset; if (from) { expand(false); open(from); } if (to) { project.views[e.target.closest('.pane').dataset.name] = to; save(); describe(); show(); } };
$('more').onclick = e => { const { name } = e.target.dataset; if (name) { project.views[name] = 'picture'; save(); describe(); show(); } };

// --- The mouse, as the host reports it. What it means is up to the programs.
let under = null; // {name, square}: the collection and square under the mouse
function point(e) {
  if (e.target.tagName !== 'CANVAS') return;
  const box = e.target.getBoundingClientRect(), [wide, high] = project.window, was = senses.held;
  // A press that began elsewhere, as when selecting text, is not one on the picture.
  senses.held = e.type !== 'pointerdown' && !was.length ? [] : [[1, 0], [4, 1], [2, 2]].filter(([bit]) => e.buttons & bit).map(([, button]) => button);
  const shift = senses.shift = Number(e.shiftKey);
  if (senses.held.some(b => !was.includes(b))) press++;
  for (const { clientX, clientY } of [...e.getCoalescedEvents?.() ?? [], e]) {
    const to = [Math.floor((clientX - box.left) / box.width * wide), Math.floor((clientY - box.top) / box.height * high)], from = senses.square ?? to;
    for (const button of senses.held) {
      const fresh = !was.includes(button) && !moves.some(m => m.button === button && m.press === press);
      if (fresh) moves.push({ button, shift, from: to, to, press }); else if (`${from}` !== `${to}`) moves.push({ button, shift, from, to, press });
    }
    senses.square = to;
  }
  under = inside(senses.square) ? { name: e.target.closest('.pane').dataset.name, square: senses.square } : null;
  if (!playing && moves.length) observe(at);
  show();
}
$('panes').addEventListener('pointerdown', e => { if (e.target.tagName === 'CANVAS') { e.preventDefault(); document.activeElement?.blur(); e.target.setPointerCapture(e.pointerId); point(e); } });
$('panes').addEventListener('pointermove', point);
for (const kind of ['pointerup', 'pointercancel']) addEventListener(kind, () => { senses.held = []; });
$('panes').addEventListener('pointerout', () => { under = null; senses.square = null; show(); });
$('panes').addEventListener('contextmenu', e => { if (e.target.tagName === 'CANVAS') e.preventDefault(); });
$('undo').onclick = undo;

// --- Keys. Space plays, and the arrows step, unless a program reads the keys.
const typing = () => /^(TEXTAREA|INPUT|SELECT)$/.test(document.activeElement?.tagName);
const keysRead = () => project.programs.some(p => sources(names, p).some(([, from]) => from === 'host::keys'));
addEventListener('keydown', e => {
  if (e.key === 'Enter' && (e.metaKey || e.ctrlKey)) { e.preventDefault(); return void play(); }
  if (typing() || e.metaKey || e.ctrlKey || e.altKey) return;
  if (!/["\\]/.test(e.key)) senses.keys.add(e.key === ' ' ? 'Space' : e.key);
  if (keysRead()) { if (e.key.startsWith('Arrow') || e.key === ' ') e.preventDefault(); return; }
  if (e.key === ' ' && document.activeElement?.tagName !== 'BUTTON') { e.preventDefault(); play(); }
  if (e.key === 'ArrowRight') { stop(); step(); }
  if (e.key === 'ArrowLeft') { stop(); go(at - 1); }
});
addEventListener('keyup', e => senses.keys.delete(e.key === ' ' ? 'Space' : e.key));
addEventListener('blur', () => { senses.keys.clear(); senses.held = []; });

// --- The editor: a textarea over a coloured copy of its text, as in the tutorial.
const INPUTS = 'inputs';
let tab, fault = null; // fault: {program, line, message}
const program = () => project.programs.find(p => p.name === tab);
const LOG = /(--.*)|("[^"]*")|(^\s*\d+)/g;
const notes = () => [...inputs.notes, ...(live?.notes ?? [])];
function repaint() {
  const bad = new Set(tab === INPUTS ? notes().map(n => n.line) : fault?.program === tab ? [fault.line] : []);
  $('text').previousElementSibling.innerHTML = color($('text').value, tab === INPUTS ? LOG : CODE, line => bad.has(line) ? 'bad' : '');
}
function edit() { // put the open tab's text in the editor
  $('text').value = tab === INPUTS ? project.log : tab === 'host' ? hostText : program().text;
  $('text').readOnly = tab === 'host';
  repaint();
}
function open(name) { tab = name; tabs(); edit(); about(); complain(fault); $('text').parentElement.scrollTo(0, 0); }
// The programs, drawn from left to right as each reads those before it, with what they read on the lines.
function tabs() {
  const wrong = name => name === INPUTS ? notes().some(n => n.line) : fault?.program === name;
  const all = [HOST, ...project.programs], reads = new Map([[INPUTS, []]]); // program -> [[from, [names]]]
  for (const p of all) {
    const by = new Map(), feeds = labels(names, p.text, 'feed');
    if (p !== HOST && feeds.length) by.set(INPUTS, feeds);
    for (const [, source] of sources(names, p)) {
      const [from, what] = source.split('::');
      by.set(from, [...by.get(from) ?? [], what]);
    }
    reads.set(p.name, [...by].filter(([from]) => from === INPUTS || all.some(q => q.name === from)));
  }
  const column = (name, path = []) => path.includes(name) ? 0 : Math.max(0, ...reads.get(name).map(([from]) => 1 + column(from, [...path, name])));
  const columns = [];
  for (const name of [...all.map(p => p.name), INPUTS]) (columns[column(name)] ??= []).push(name);
  // Beside each other, in the order of what they read, so that fewer lines cross.
  const rank = name => { const rows = reads.get(name).map(([from]) => columns[column(from)].indexOf(from)); return rows.reduce((a, b) => a + b, 0) / rows.length; };
  for (const list of columns.slice(1)) list?.sort((a, b) => rank(a) - rank(b));
  $('tabs').innerHTML = '<svg aria-hidden="true"></svg>' + Array.from(columns, list => `<div>${(list ?? []).map(n => `<button role="tab" data-tab="${n}" aria-selected="${n === tab}" class="${wrong(n) ? 'wrong' : ''}">${n}</button>`).join('')}</div>`).join('');
  const home = $('tabs').getBoundingClientRect(), place = name => { const b = $('tabs').querySelector(`[data-tab="${name}"]`).getBoundingClientRect(), x = b.left - home.left, y = b.top - home.top; return { x, y, right: x + b.width, mid: x + b.width / 2, center: y + b.height / 2, bottom: y + b.height, row: columns[column(name)].indexOf(name), column: column(name) }; };
  let lane = 0;
  $('tabs').firstChild.innerHTML = [...reads].flatMap(([to, list]) => list.map(([from, what]) => {
    const a = place(from), b = place(to), span = b.column - a.column, text = what.slice(0, 2).join(', ') + (what.length > 2 ? ', …' : '');
    const over = span > 1 && !a.row && !b.row, top = a.y - 10 - 13 * (lane % 4), turn = (a.right + b.x) / 2; // a line past other programs goes over or under them
    if (over) lane++;
    const line = over ? `M${a.mid},${a.y} C${a.mid},${top} ${b.mid},${top} ${b.mid},${b.y}` : span > 1 ? `M${a.right},${a.center} H${b.x - 50} C${b.x - 20},${a.center} ${b.x - 30},${b.center} ${b.x},${b.center}`
      : `M${a.right},${a.center} C${turn},${a.center} ${turn},${b.center} ${b.x},${b.center}`;
    const [x, y] = over ? [(a.mid + b.mid) / 2, a.y + (top - a.y) * .75 + 3] : span > 1 ? [a.right + 45, a.center - 5] : [turn, (a.center + b.center) / 2 - 5];
    const label = !over && (b.x - a.right) < 8 * text.length ? '' : text;
    return `<g class="${[from, to].includes(tab) ? 'on' : ''}"><title>${what.join(', ')}</title><path d="${line}"/><text x="${x}" y="${y}">${label}</text></g>`;
  })).join('');
}
$('tabs').onclick = e => { if (e.target.dataset.tab) open(e.target.dataset.tab); };
$('add').onclick = () => {
  const typed = prompt('A name for the new program')?.trim();
  if (!typed) return;
  const [name, rest] = names.nameIn(typed);
  if (!name || rest || [INPUTS, 'host', ...project.programs.map(p => p.name)].includes(name)) return alert('Use letters, digits and _, and a name that is not taken.');
  project.programs.push({ name, text: 'feed rows : ((int, int), ());\n\noutput picture = rows;\n', bindings: {} });
  save(); open(name); build();
};
// Where the open program's inputs come from.
function about() {
  const p = program();
  if (!p) { $('about').innerHTML = tab === INPUTS ? '<span class="soft">Rows for each <code>feed</code> declaration, by step. They stay when a program changes.</span>' : '<span class="soft">The page feeds this program what the mouse and keys do. Others bind their inputs to its outputs.</span>'; return; }
  const all = live?.collections ?? [], shapeOf = name => all.find(c => c.name === name)?.shape;
  const lines = labels(names, p.text).map(label => {
    const from = p.bindings[label] ?? '', shape = shapeOf(from) ?? shapeOf(`${p.name}.${label}`);
    const options = all.filter(c => !c.input && c.program !== p.name && (!shape || c.shape === shape)).map(c => c.name);
    if (from && !options.includes(from)) options.push(from);
    return `<label>${label} <select data-input="${label}"><option value="">choose an output</option>${options.map(o => `<option${o === from ? ' selected' : ''}>${o}</option>`).join('')}</select></label>`;
  });
  $('about').innerHTML = `${lines.length ? '<span class="soft">Reads</span> ' : ''}${lines.join('')}${project.programs.length > 1 ? `<button class="plain" id="remove">Remove ${p.name}</button>` : ''}`;
}
$('about').onchange = e => { const { input } = e.target.dataset; if (input) { program().bindings[input] = e.target.value; save(); tabs(); build(); } };
$('about').onclick = e => {
  if (e.target.id !== 'remove') return;
  // Warn about the inputs that will need new bindings.
  const rest = project.programs.filter(p => p.name !== tab), cut = rest.flatMap(p => sources(names, p).filter(([, from]) => from.split('::')[0] === tab).map(([label]) => [p, label]));
  if (!confirm(`Remove the program ${tab}?${cut.length ? ` These inputs will need new bindings: ${cut.map(([p, label]) => `${p.name}.${label}`).join(', ')}.` : ''}`)) return;
  for (const p of rest) for (const [label, from] of Object.entries(p.bindings)) if (from.split('::')[0] === tab) delete p.bindings[label];
  project.programs = rest;
  save(); open(project.programs[0].name); build();
};

// Half-typed text is usually wrong, so a good result shows at once, and a mistake waits for a rest.
let resting = 0, soon = 0;
function complain(e) {
  fault = e;
  if (resting && e) return;
  tabs(); repaint();
  $('error').textContent = e ? `${e.program ? `${e.program}${e.line ? `, line ${e.line}` : ''}: ` : ''}${e.message}${live && !live.lost ? '\nThe last version that worked is still running.' : ''}` : '';
  if (!e) noted();
}
// Rows left out of the run are not mistakes that stop anything.
function noted() {
  if (fault) return;
  const out = notes(), why = [...new Set(out.map(n => n.message))];
  $('error').textContent = out.length ? `${out.length} ${out.length === 1 ? 'line' : 'lines'} of the inputs left out. ${why.slice(0, 3).join('. ')}.` : '';
  tabs(); if (tab === INPUTS) repaint();
}
$('text').addEventListener('input', () => {
  if (tab === INPUTS) { project.log = $('text').value; logged(); } else program().text = $('text').value;
  save(); if (fault?.program === tab) fault = { ...fault, line: 0 };
  // A new input needs a binding before the program can run.
  repaint(); tabs(); about();
  clearTimeout(resting); resting = setTimeout(() => { resting = 0; complain(fault); }, 1200);
  clearTimeout(soon); soon = setTimeout(build, 200);
});
$('text').addEventListener('keydown', e => {
  if (e.key === 'Escape') $('text').blur();
  if (e.key !== 'Tab' || e.shiftKey || $('text').readOnly) return;
  e.preventDefault(); document.execCommand('insertText', false, '    ');
});

// --- Controls.
$('play').onclick = play;
$('next').onclick = () => { stop(); step(); };
$('back').onclick = () => { stop(); go(at - 1); };
$('time').oninput = () => { stop(); go(Number($('time').value)); };
$('rewind').onclick = rewind;
$('rate').onchange = () => { project.rate = Number($('rate').value); save(); };
for (const [id, i] of [['wide', 0], ['high', 1]]) $(id).onchange = () => { project.window[i] = Math.max(1, Math.min(200, Math.floor(+$(id).value) || 1)); $(id).value = project.window[i]; save(); if (live) { describe(); show(); } };
const measure = () => { if (project) { tabs(); show(); } };
addEventListener('resize', measure);
document.fonts?.addEventListener('loadingdone', measure);
async function start(id, fresh) {
  stop();
  // Keep older copies when a sample changes its programs or bindings.
  const key = samples[id].revision ? id + '@' + samples[id].revision : id;
  if (fresh) delete saved.projects[key];
  const p = saved.projects[key] ?? await fetchProject(id);
  style = samples[id].style ? await read('projects/' + samples[id].style) : '';
  closeViews();
  $('work').classList.remove('expanded');
  $('expand').textContent = 'Expand';
  saved.open = id; saved.projects[key] = project = p; save();
  live?.close(); live = null; broken = null; fault = null; shown.clear(); dropScenes();
  $('panes').innerHTML = $('more').innerHTML = $('error').textContent = '';
  $('project').value = id; $('rate').value = p.rate; $('wide').value = p.window[0]; $('high').value = p.window[1];
  logged(); open(p.programs[0].name); rewind(); if (!samples[id].interactive) play();
}
$('project').innerHTML = Object.entries(samples).map(([id, s]) => `<option value="${id}">${esc(s.title)}</option>`).join('');
$('project').onchange = () => {
  const id = $('project').value;
  history.replaceState(null, '', '#' + id);
  start(id);
};
addEventListener('hashchange', () => {
  const id = location.hash.slice(1);
  if (Object.hasOwn(samples, id) && id !== saved.open) start(id);
});
$('reset').onclick = () => { if (confirm(`Drop your changes to “${samples[saved.open].title}”?`)) start(saved.open, true); };
recolor();
const requested = location.hash.slice(1);
start(Object.hasOwn(samples, requested) ? requested : saved.open);
})().catch(e => { document.getElementById('step').textContent = 'The page did not start. ' + e.message; });
