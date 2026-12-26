# The DDIR tutorial

A web page that teaches DDIR, with DDIR running inside it.
Each lesson has a program, rows to run it on, and a task that the page checks.

## See it, change it

```
interactive/tutorial/build-wasm.sh
python3 -m http.server 8317 --directory interactive/tutorial/page
```

Then open <http://localhost:8317>.
The build needs `rustup target add wasm32-unknown-unknown`, once.

After a change to the files in `page/`, reload the page.
After a change to DDIR, run `build-wasm.sh` again and reload.

## Test it

```
node interactive/tutorial/test.mjs
```

This runs every lesson's program and answer.
It fails if one does not run, if an answer gives no rows, or if a lesson starts with its task already done.
It cannot tell whether an answer is right: the answer is what everything else is checked against.
CI runs it, so a change to the language must bring the lessons along.
Name lessons to run only those, as in `test.mjs loops windows`.

## How a task is checked

DDIR runs the reader's program and the lesson's answer side by side, each on its own copy of the log.
A third program has one line for each output, `output "x" = mine - right;`, and it must produce nothing at any time.
Anything it does produce is the mistake the page reports.
The page does this on two logs, and `test.mjs` does the same.

## What is here

| File | Purpose |
|---|---|
| `page/lessons.js` | the lessons: text, program, rows, task, hint and answer |
| `page/engine.js` | runs one program on one log, checks it against an answer, and finds the line an error is on |
| `page/page.js` | editors, the time grid, checking a task, and the word list |
| `page/index.html` | layout and styles |
| `src/lib.rs` | the in-process DDIR server, behind functions that JavaScript can call |
| `page/ddir.wasm` | made by `build-wasm.sh`, and not in the repository |

The page is the files in `page/` and nothing else, so any host that serves files can show it.
