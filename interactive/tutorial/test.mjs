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

// The checker itself, on one small task: the outcome is the mistakes left, or an error.
if (!only.length) {
  const answer = 'enum Size = Big | Small int; enum Name = Known Size | Unknown;\nlet a = input "a" : (int, Name); output "same" = a; output "keys" = a | map((k, _) -> (k, ()));';
  const swapped = answer.replace('Big | Small int', 'Small int | Big'), log = 'a (1, Known(Small(3)))\na (2, Unknown)\na (3, Known(Big))';
  for (const [what, program, names, wanted] of [
    ['enums in inputs and outputs', answer, undefined, 0],
    ['an enum in another order in an input', swapped, ['keys'], 0],
    ['an enum in another order in an output', swapped, ['same'], 'answers'],
    ['a missing row', answer.replace('= a;', '= a | filter((k, _) -> (k, 1) ne);'), undefined, 1],
    ['an output the answer does not have', answer, ['keys', 'kees'], 'answers'],
  ]) {
    const r = runDDIR(module, { program, log, width: 1, horizon: [0], still: true, answer: { program: answer, log, names } });
    if ((r.where ?? r.mistakes.length) !== wanted) { failures++; console.log(`the checker, on ${what}: ${r.error ?? JSON.stringify(r.mistakes)}`); }
  }
  const windows = await loadLessons(async file => String(read(file)).replace(/\n/g, '\r\n'));
  if (JSON.stringify(windows) !== JSON.stringify(LESSONS)) { failures++; console.log('Lessons with CRLF line endings read differently'); }
}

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
