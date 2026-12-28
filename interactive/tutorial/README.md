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

After a change to the files in `page/`, lessons included, reload the page.
After a change to DDIR, run `build-wasm.sh` again and reload.

## Write a lesson

Each lesson is a Markdown file in `page/lessons/`, and `lessons.txt` there lists them in order under the parts they belong to.
[`windows.md`](page/lessons/windows.md) is a good one to copy.

A lesson is a `#` title, then its text, then `## Task` and `## Hint` if it has a task.
The text can use paragraphs, `` `code` `` and `*emphasis*`, and nothing else.
The rest is in named blocks, such as `` ```program ``, which can go anywhere in the file:

| Block | Holds |
|---|---|
| `program` | the program the lesson starts with |
| `rows` or `log` | what to run it on: plain rows, for a lesson without times, or rows with times |
| `settings` | `last`, the last time to run to, which a lesson with a `log` needs; and others below |
| `solution` | a program that does the task |
| `extra` | a second set of rows, used only to check the task |
| `task-log` | a log for the task, when the lesson's own does not suit it |
| `solution-log` | the rows or log that do the task, for a task that changes them; without a `solution`, the program stays as it is |

The other settings are `show`, the time to show first; `check`, the outputs to check, when not all of the solution's; `view: cells`, to draw rows as a grid; and `free: yes`, to let the reader choose the times.
A time with two parts is written `last: 3, 3`, and makes every time in the lesson have two.

The page keeps what you type into its editors, and shows that in place of the file.
If a change to a program does not appear, press "Start this lesson over", or "Start every lesson over" under the list of lessons.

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
A third program has one line for each output, `output x = mine - right;`, and it must produce nothing at any time.
Anything it does produce is the mistake the page reports.

After the last time the input ends, and both programs run on until they have nothing left to do, or for 100 more times.
Every change they produce in that time counts, however late it is.
So a program cannot be right only for the times the page shows.
If the answer finishes and the reader's program does not, the page says so and does not accept it.

When a task changes both the program and its rows, the reader's program also runs on the right rows.
That tells the page which of the two to correct.
The page does this on two logs, and `test.mjs` does the same.

## What is here

| File | Purpose |
|---|---|
| `page/lessons/` | the lessons |
| `page/lessons.js` | reads the lessons |
| `page/engine.js` | runs one program on one log, checks it against an answer, and finds the line an error is on |
| [`FRAMES.md`](FRAMES.md) | how to read owned binary output from a playground session |
| `page/frames.js` | reads a binary frame as typed columns |
| `page/colors.js` | colors programs and logs in the editors |
| `page/page.js` | editors, the time grid, checking a task, and the word list |
| `page/index.html` | layout and styles |
| `page/playground/` | [the playground](page/playground/README.md), a page for writing programs, which shares `engine.js` and `colors.js` |
| `src/lib.rs` | the in-process DDIR server, behind functions that JavaScript can call |
| `page/ddir.wasm` | made by `build-wasm.sh`, and not in the repository |

The page is the files in `page/` and nothing else, so any host that serves files can show it.
