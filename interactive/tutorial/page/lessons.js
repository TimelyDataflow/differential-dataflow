// Reads the lessons. `lessons/lessons.txt` lists them in order, indented under the name of their
// part, and each is a Markdown file. The README says how to write one.
const BLOCKS = ['settings', 'program', 'rows', 'log', 'solution', 'extra', 'task-log', 'solution-log'];
const SETTINGS = ['last', 'show', 'check', 'view', 'free'];

// Prose is paragraphs with `code` and *emphasis*, and straight quotes become curly outside code.
function inline(text) {
  const plain = s => s.replace(/&/g, '&amp;').replace(/</g, '&lt;');
  return text.trim().split(/(`[^`]+`)/).map((s, i) => i % 2 ? `<code>${plain(s.slice(1, -1))}</code>`
    : plain(s).replace(/\*([^*]+)\*/g, '<em>$1</em>').replace(/(^|[\s(])"/g, '$1“').replace(/"/g, '”').replace(/'/g, '’')).join('');
}
const paragraphs = text => text.trim().split(/\n\s*\n/).map(p => `<p>${inline(p)}</p>`).join('\n');

function readLesson(id, part, source) {
  const bad = what => { throw Error(`lessons/${id}.md: ${what}`); };
  const known = (what, names, name) => names.includes(name) || bad(`${what} "${name}" is not one of ${names.join(', ')}`);
  const blocks = {};
  const prose = source.replace(/^```(.*)\n([\s\S]*?)\n```$/gm, (_, name, body) => { known('The block', BLOCKS, name); blocks[name] = body; return ''; });
  if (prose.includes('```')) bad('A block does not end');
  const [before, title, text, ...rest] = prose.split(/^#+ (.*)$/m), sections = {}, settings = {};
  if (before.trim() || !title) bad('It should start with "# " and a title');
  for (let i = 0; i < rest.length; i += 2) { known('The section', ['Task', 'Hint'], rest[i]); sections[rest[i]] = inline(rest[i + 1]); }
  for (const line of blocks.settings?.split('\n') ?? []) { const [name, value] = line.split(/:\s*/); known('The setting', SETTINGS, name); settings[name] = value.split(/,\s*/); }

  const still = 'rows' in blocks, log = blocks.rows ?? blocks.log, horizon = still ? [0] : settings.last?.map(Number);
  if (!blocks.program || log === undefined) bad('It needs a block for the program and one for its rows or log');
  if (!horizon) bad('A lesson with a log needs the setting "last", the last time to run to');
  const solutionLog = blocks['solution-log'], taskLog = blocks['task-log'];
  if (sections.Task && !(blocks.solution ? blocks.extra : solutionLog)) bad('A task needs the blocks "solution" and "extra", or "solution-log"');
  return { id, part, title, text: paragraphs(text), program: blocks.program, log, still, horizon, width: horizon.length, at: settings.show?.map(Number),
    task: sections.Task, hint: sections.Hint, solution: blocks.solution, extra: blocks.extra, taskLog, solutionLog,
    check: settings.check, view: settings.view?.[0], free: 'free' in settings };
}

// `read` returns a promise of the text of a file.
async function loadLessons(read) {
  const text = async path => (await read(path)).replace(/\r\n/g, '\n');
  const order = []; let part;
  for (const line of (await text('lessons/lessons.txt')).split('\n').filter(l => l.trim())) {
    if (/^\s/.test(line)) order.push([line.trim(), part]); else part = line.trim();
  }
  return Promise.all(order.map(async ([id, part]) => readLesson(id, part, await text(`lessons/${id}.md`))));
}

// What to run to check a reader's work on a lesson's task: their program on the
// lesson's log, and then on other rows if there are any. When the task is to change the log, their own log
// comes first. If the program changes too, it then also runs on the right log, to tell which one is wrong.
function checks(l, program, log) {
  const answer = log => ({ program: l.solution ?? l.program, log, names: l.check });
  const on = (log, right = log) => ({ program, log, answer: answer(right) });
  const logs = l.solutionLog ? l.solution ? [l.solutionLog] : [] : [l.taskLog ?? l.log];
  return [...l.solutionLog ? [on(log, l.solutionLog)] : [], ...[...logs, ...l.extra ? [l.extra] : []].map(log => on(log))];
}
