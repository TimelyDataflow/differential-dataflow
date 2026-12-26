// Runs every lesson as the page does. Each program must run. On each task, DDIR subtracts the
// answer from the work: that must leave nothing for the answer itself, and something for the
// program or log the lesson starts with. `node test.mjs [lesson ...]`
import fs from 'node:fs';
const read = file => fs.readFileSync(new URL(`page/${file}`, import.meta.url));
const { loadLessons, checks, runDDIR } = new Function(`${read('engine.js')}\n${read('lessons.js')}\nreturn { loadLessons, checks, runDDIR };`)();
const LESSONS = await loadLessons(async file => String(read(file)));
const module = new WebAssembly.Module(read('ddir.wasm'));

let failures = 0;
const only = process.argv.slice(2);
for (const l of LESSONS.filter(l => !only.length || only.includes(l.id))) {
  const run = job => runDDIR(module, { width: l.width, horizon: l.horizon, still: l.still, ...job });
  const expect = (what, r, ok = !r.error) => { if (!ok) { failures++; console.log(`${l.id}: ${what}${r.error ? `: ${r.where}${r.line ? `, line ${r.line}` : ''}: ${r.error}` : ''}`); } };
  expect('the program fails', run(l));
  if (!l.task) continue;
  for (const job of checks(l, l.solution ?? l.program, l.solutionLog)) {
    const r = run(job), names = l.check ?? r.outputs?.map(o => o.name);
    expect('the answer fails', r);
    expect('the answer has mistakes', r, !r.mistakes?.length);
    expect('the answer has no rows', r, r.changes?.some(c => names.includes(c.name)));
  }
  const starts = checks(l, l.program, l.log).map(run);
  expect('the task is already done', starts[0], starts.some(r => r.error || r.mistakes.length));
}
console.log(failures ? `${failures} failures` : 'every lesson works');
process.exitCode = failures ? 1 : 0;
