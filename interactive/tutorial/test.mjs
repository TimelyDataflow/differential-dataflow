// Runs every lesson as the page does. The programs must run, each task must have an answer that
// works, and the program a lesson starts with must not already pass. `node test.mjs [lesson ...]`
import fs from 'node:fs';
const read = file => fs.readFileSync(new URL(`page/${file}`, import.meta.url));
const { LESSONS, runDDIR } = new Function(`${read('engine.js')}\n${read('lessons.js')}\nreturn { LESSONS, runDDIR };`)();
const module = new WebAssembly.Module(read('ddir.wasm'));

let failures = 0;
const only = process.argv.slice(2);
for (const l of LESSONS.filter(l => !only.length || only.includes(l.id))) {
  const fail = what => { failures++; console.log(`${l.id}: ${what}`); };
  const run = (what, program, log) => {
    const r = runDDIR(module, { program, log, width: l.width, horizon: l.horizon, still: l.still });
    if (r.error) fail(`${what}: ${r.where}${r.line ? `, line ${r.line}` : ''}: ${r.error}`);
    return r;
  };
  // The answers in the outputs a task is about, as text.
  const answers = (r, names) => r.changes.filter(c => names.includes(c.name)).map(c => [c.name, c.time, c.row.text, c.diff].join('\t')).sort().join('\n');

  const start = run('the program', l.program, l.log);
  if (start.error || !l.task) continue;
  // As in the page's `check`: a task about the log has one log, and the others are tried on two.
  const pairs = l.solutionLog ? [[start, run('the answer', l.program, l.solutionLog)]]
    : [l.taskLog ?? l.log, l.extra].map(log => [runDDIR(module, { ...l, log }), run('the answer', l.solution, log)]);
  if (pairs.some(([, right]) => right.error)) continue;
  const names = l.check ?? pairs[0][1].outputs.map(o => o.name);
  if (pairs.some(([, right]) => !answers(right, names))) fail('the answer has no rows');
  if (pairs.every(([mine, right]) => !mine.error && answers(mine, names) === answers(right, names))) fail('the program already passes');
}
console.log(failures ? `${failures} failures` : 'every lesson works');
process.exitCode = failures ? 1 : 0;
