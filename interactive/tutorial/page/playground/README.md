# The DDIR playground

A page for writing DDIR programs, drawing on their inputs, and moving through time.
It uses the tutorial's `engine.js`, `colors.js` and `ddir.wasm`, and is served with it.

```
interactive/tutorial/build-wasm.sh
python3 -m http.server 8318 --directory interactive/tutorial/page
```

Then open <http://localhost:8318/playground/>, and test with `node interactive/tutorial/page/playground/test.mjs`.

## How it works

The page reports what it observes and shows collections, and DDIR programs decide what the observations mean.
In the glider's project, there are four:

| Program | Reads | Does |
|---|---|---|
| [`host`](host.ddp) | what the page observes | publishes the clock, the mouse and the keys |
| [`brush`](projects/brush.ddp) | `host` | turns the mouse's movements into squares drawn and erased |
| [`life`](projects/glider/life.ddp) | `host`, `brush` and the `inputs` tab | the Game of Life |
| [`paint`](projects/glider/paint.ddp) | `host` and `life` | turns the board into a picture in color |

The page draws this above the editor, with the collections that each reads from the others on the lines between them.
The lantern's project has the same shape, with [`lantern`](projects/lantern/lantern.ddp) in the place of `life`.

A project is some programs, the bindings of their inputs, a log of rows for the other inputs, and how to show the results.
`projects/` has the ones the page starts with, and the browser keeps the reader's copies.

Every program is an ordinary `.ddp` file, installed in one in-process server.
A binding makes an input read another program's output, as `load p from p.ddp near=life::near` does on a server.
An input without a binding is fed from the log, in the `inputs` tab.

A program reads the mouse by binding an input to `host::mouse`.
Steps are slower than hands, so `host::motion` holds everything the mouse did during a step with a button down, in order.
What `brush` makes of it is cells in Life, which then live by the rules, and walls in the lantern, which stay.

The page draws an output by its shape: `((x, y), ())` as squares, `((x, y), n)` as a heatmap, and `((x, y), (red, green, blue))` as a picture.
Any output can be shown as rows instead.

## Time

Steps advance at a steady rate, whether or not anything is fed, so a program with a root `var` and `set` runs on its own.
Playing keeps one instance of DDIR and feeds it.

The page records what it observed at each step.
Playing past the last step records, and playing over old steps replays them.
A press adds to the step on show, even an old one, and the later steps are run again.
Reloading the page starts a new recording.

Changing a program, or a step already done, starts a new instance and runs everything again from step 0.
The new one is shown once it reaches the step on show, so a program with a mistake leaves the last good one running.
