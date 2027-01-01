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
  const answer = 'enum Size = Big | Small int; enum Name = Known Size | Unknown;\nfeed a : (int, Name); output same = a; output keys = a | map((k, _) -> (k, ()));';
  const swapped = answer.replace('Big | Small int', 'Small int | Big'), log = 'a (1, Known(Small(3)))\na (2, Unknown)\na (3, Known(Big))';
  for (const [what, program, names, wanted] of [
    ['enums in inputs and outputs', answer, undefined, 0],
    ['an enum in another order in an input', swapped, ['keys'], 0],
    ['an enum in another order in an output', swapped, ['same'], 'answers'],
    ['a missing row', answer.replace('= a;', '= a | filter((k, _) -> (k, 1) ne);'), undefined, 1],
    ['an output the answer does not have', answer, ['keys', 'kees'], 'page'],
  ]) {
    const r = runDDIR(module, { program, log, width: 1, horizon: [0], still: true, answer: { program: answer, log, names } });
    if ((r.where ?? r.mistakes.length) !== wanted) { failures++; console.log(`the checker, on ${what}: ${r.error ?? JSON.stringify(r.mistakes)}`); }
  }
  // Outputs may have the names the checker would give its own inputs.
  const clash = 'feed a : (int, ()); output mine0 = a; output right0 = a; output xmine0 = a; output xxright1 = a;';
  const same = runDDIR(module, { program: clash, log: 'a (1, ())', width: 1, horizon: [0], still: true, answer: { program: clash, log: 'a (1, ())' } });
  if (same.mistakes?.length !== 0) { failures++; console.log(`the checker, on outputs named like its inputs: ${same.error ?? JSON.stringify(same.mistakes)}`); }
  // An answer that does not run is the page's mistake, and not the reader's.
  const blamed = runDDIR(module, { program: answer, log, width: 1, horizon: [0], still: true, answer: { program: 'output "same" = a;', log } });
  if (blamed.where !== 'page') { failures++; console.log(`the checker blames the ${blamed.where} for a mistake in the answer`); }
  // Nor is a number too large for DDIR, which is found only when the programs run.
  const large = 'a (1, 99999999999999999999)';
  for (const [mine, right, where] of [[log, large, 'page'], [large, log, 'log'], [large, large, 'log']]) {
    const r = runDDIR(module, { program: answer, log: mine, width: 1, horizon: [0], still: true, answer: { program: answer, log: right } });
    if (r.where !== where) { failures++; console.log(`the checker blames the ${r.where} and not the ${where} for a number that is too large`); }
  }
  // Right at every time shown, and not after: rows that come late, and a loop with no end.
  const base = 'feed a : (int, ()); output same = a;', turn = 'var n : (int, ()); set n = a + n | map((k, _) -> ((k, 1) add, ())) ';
  for (const [what, end, wanted] of [
    ['a program that finishes', '| filter((k, _) -> (k, 9) lt); output same = a + (n | filter((k, _) -> (k, 20) eq));', [0, false]],
    ['a row that comes late', '| filter((k, _) -> (k, 9) lt); output same = a + (n | filter((k, _) -> (k, 8) eq));', [1, false]],
    ['a row that comes much later', '; output same = a + (a | lift | delay((_, (_, (t))) -> ((t, 500) add)) | map((k, _) -> (k, ())));', [1, false]],
    ['a program that never finishes', '; output same = a + (n | filter((k, _) -> (k, 0) lt));', [0, true]],
  ]) {
    const log = '0 a + (1, ())\n1 a - (1, ())', r = runDDIR(module, { program: base.replace(/output.*/, turn) + end, log, width: 1, horizon: [5], answer: { program: base, log } });
    if (r.error || Math.min(r.mistakes.length, 1) !== wanted[0] || r.endless !== wanted[1]) { failures++; console.log(`the checker, on ${what}: ${r.error ?? JSON.stringify([r.mistakes, r.endless])}`); }
  }
  // A task that changes the program and the rows, with the rows right and the program wrong.
  const parts = LESSONS.find(l => l.id === 'parts'), tries = checks(parts, parts.solution.replace(' - returned', ''), parts.solutionLog);
  if (!runDDIR(module, { width: parts.width, horizon: parts.horizon, still: true, ...tries[1] }).mistakes?.length) { failures++; console.log('the checker blames the rows for a mistake in the program'); }
  // The page takes the line of an unclosed bracket from the message, not from where the statement starts, or from a name.
  for (const [program, line] of [['let b = a\n  | map((k, v) -> (k, (v, 1) add);', 2], ['let "sales on line 42 today" = a;', 1]]) {
    const r = runDDIR(module, { program, log: '', width: 1, horizon: [0], still: true });
    if (r.line !== line) { failures++; console.log(`a mistake on line ${line} is reported on line ${r.line}: ${r.error}`); }
  }
  // Names in any script, and `é` typed as one character or as two, in the program and in the log.
  const e = '\u{e9}', ee = 'e\u{301}';
  const ventes = `enum État = pay${ee} int | 未払い; enum 𝒯 = infini | b;\nfeed v${ee}lo : (int, État); feed 数量 : (int, 𝒯);\noutput ${e}t${ee} = v${e}lo;\noutput β = 数量;`;
  const lines = [`v${e}lo (1, pay${ee}(3))`, `v${ee}lo (2, 未払い)`, '数量 (7, infini)'], wrote = `(1, pay${e}(3)) (2, 未払い) (7, infini)`;
  for (const [still, log] of [[true, lines.join('\n')], [false, lines.map(l => '0 ' + l.replace(' ', ' + ')).join('\n')]]) {
    const r = runDDIR(module, { program: ventes, log, width: 1, horizon: [0], still, answer: { program: ventes, log, names: [`${ee}t${e}`, 'β'] } });
    const rows = r.fed?.map(f => f.row.text).join(' ');
    if (r.mistakes?.length !== 0 || rows !== wrote) { failures++; console.log(`names in other scripts: ${r.error ?? JSON.stringify([rows, r.mistakes])}`); }
  }
  // DDIR decides what a name is: these letters came in Unicode 17 and 18, and JavaScript here may not know them.
  for (const letter of ['\u{16ea0}', '\u{558}']) {
    const program = `enum E = ${letter} int | b; feed ${letter} : (int, E);\noutput x${letter} = ${letter};`;
    for (const [still, log] of [[true, `${letter} (1, ${letter}(2))`], [false, `0 ${letter} + (1, ${letter}(2))`]]) {
      const r = runDDIR(module, { program, log, width: 1, horizon: [0], still }), rows = r.changes?.map(c => `${c.name} ${c.row.text}`).join();
      if (rows !== `x${letter} (1, ${letter}(2))`) { failures++; console.log(`a name in a letter new to Unicode: ${r.error ?? rows}`); }
    }
    const { line } = runDDIR(module, { program: `feed a${letter} : (int, int);\noutput b = a;`, log: '', width: 1, horizon: [0], still: true });
    if (line !== 2) { failures++; console.log(`a mistake on line 2, after a longer name, is reported on line ${line}`); }
  }
  // A mistake is found by its name, also as part of longer names, and beside characters that JavaScript counts as two.
  for (const [program, line] of [[`feed a : (int, int);\noutput m${e}t${ee} = a;\noutput b = ${ee}t${ee};`, 3], ['feed 𝒯𝒯𝒯𝒯𝒯𝒯𝒯𝒯 : (int, int);\noutput b = 𝒯𝒯𝒯𝒯𝒯𝒯𝒯𝒯\n  | map((k, v) -> (k, (v, 1) ad));', 3]]) {
    const r = runDDIR(module, { program, log: '', width: 1, horizon: [0], still: true });
    if (r.line !== line) { failures++; console.log(`a mistake on line ${line} is reported on line ${r.line}: ${r.error}`); }
  }
  // Point at the bare use, whether its outer declaration comes before or after it.
  for (const [program, line] of [
    ['let r = region {\n    -- x is outside\n    let y = x;\n};\noutput out = r::y;\nfeed x : (int, int);', 3],
    ['feed x : (int, int);\nr: {\n    let a = ::x;\n    let y = a + x;\n}\noutput out = r::y;', 4],
  ]) {
    const r = runDDIR(module, { program, log: '', width: 1, horizon: [0], still: true });
    if (r.line !== line || !r.error?.includes('write `::x`')) { failures++; console.log(`bare name on line ${line} reported on line ${r.line}: ${r.error}`); }
  }
  // A string in the log may hold a --.
  const dashes = runDDIR(module, { program: 'feed a : (int, List(int));\noutput b = a;', log: 'a (1, "x -- y") -- note', width: 1, horizon: [0], still: true });
  if (dashes.changes?.[0].row.text !== '(1, "x -- y")') { failures++; console.log(`a string that holds a --: ${dashes.error ?? JSON.stringify(dashes.changes)}`); }
  // An input's number is not cut to the 32 bits of a WebAssembly `usize`.
  const { error, inputs } = runDDIR(module, { program: 'feed 4294967296 as x : (int, int);\noutput a = x;', log: '', width: 1, horizon: [0], still: true });
  if (!error?.includes('too large')) { failures++; console.log(`input 4294967296 is read as ${error ?? inputs[0].name}`); }
  const windows = await loadLessons(async file => String(read(file)).replace(/\n/g, '\r\n'));
  if (JSON.stringify(windows) !== JSON.stringify(LESSONS)) { failures++; console.log('Lessons with CRLF line endings read differently'); }
}

for (const l of LESSONS.filter(l => !only.length || only.includes(l.id))) {
  const run = job => runDDIR(module, { width: l.width, horizon: l.horizon, still: l.still, ...job });
  const expect = (what, r, ok = !r.error) => { if (!ok) { failures++; console.log(`${l.id}: ${what}${r.error ? `: ${r.where}${r.line ? `, line ${r.line}` : ''}: ${r.error}` : ''}`); } };
  expect('the program fails', run(l));
  if (!l.task) continue;
  for (const job of checks(l, l.solution ?? l.program, l.solutionLog)) {
    const r = run(job), names = l.check?.map(n => n.normalize('NFC')) ?? r.outputs?.map(o => o.name);
    expect('the answer fails', r);
    expect('the answer has mistakes', r, !r.mistakes?.length);
    expect('the answer has no rows', r, r.changes?.some(c => names.includes(c.name)));
  }
  const starts = checks(l, l.program, l.log).map(run);
  expect('the task is already done', starts[0], starts.some(r => r.error || r.mistakes.length));
}
console.log(failures ? `${failures} failures` : 'every lesson works');
process.exitCode = failures ? 1 : 0;
