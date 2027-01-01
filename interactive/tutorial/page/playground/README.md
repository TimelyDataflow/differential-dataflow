# The DDIR playground

A page for writing DDIR programs, drawing on their inputs, and moving through time.
It uses the tutorial's `engine.js`, `colors.js` and `ddir.wasm`, and is served with it.

```
interactive/tutorial/build-wasm.sh
python3 -m http.server 8318 --directory interactive/tutorial/page
```

Then open <http://localhost:8318/playground/>, and test with `node interactive/tutorial/page/playground/test.mjs`.

To consume [owned binary output frames](../../FRAMES.md), load `../frames.js` alongside `session.js` and call `session.moreFrames(events, to)`.
The page uses `session.more(events, to)` for its text views.

For browser checks, start the same server and run the following from the repository root with Chrome installed.
The test uses a fresh browser profile and exercises the worker, the timeline and the HTML panes.

```sh
npm install --prefix target/browser --no-save playwright-core
(cd target/browser && node --input-type=module < ../../interactive/tutorial/page/playground/test-browser.mjs)
```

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
Each `input` needs a binding.
Use `feed` for rows supplied by the log in the `inputs` tab.

A program reads the mouse by binding an input to `host::mouse`.
Steps are slower than hands, so `host::motion` holds everything the mouse did during a step with a button down, in order.
What `brush` makes of it is cells in Life, which then live by the rules, and walls in the lantern, which stay.

The page draws an output by its shape: `((x, y), ())` as squares, `((x, y), n)` as a heatmap, and `((x, y), (red, green, blue))` as a picture.
It draws a collection of [parts](#scenes-in-3d) as a scene in 3D.
It draws a collection of [HTML nodes and properties](#html) as an interactive pane.
Any output can be shown as rows instead.

## HTML

Open [Catch me](./#catch) or the [spreadsheet](./#sheet).
Both publish one collection of this shape.
The order of the variants matters.

```ddp
type Text = List(int);
enum Html = Node (int, int, Text) | Attribute (Text, Text) | Label Text
          | Decimal float | Position (int, int);
input event : ((), (int, int, Text, int, int));
let once = event | map(_ -> ((), ()));
output html = (once | map(_ -> (1, (0, 1, "button") inject Node)))
            + (event | map((_, (_, id, _, _, _)) ->
                (1, ((id, 1) eq, "Clicked!", "Click me") select inject Label)));
```

Bind `event` to `host::event`.
Each row has a nonzero integer node id as its key.
A `Node` gives the parent id, sibling order and tag.
Parent zero is the pane and ties in sibling order go by id.
Use integers that JavaScript can represent exactly.

Each node has one tag for its lifetime, at most one value per attribute, one label or decimal, and one optional position in CSS pixels.
Text is a list of UTF-8 bytes.
[The renderer](html.js) accepts a small set of tags and attributes and treats labels as plain text.
Each pane has its own shadow root.
A project can name a stylesheet in [the project list](projects/projects.json).
At each completed step the renderer applies the changes together, so replacing a number by text works in either arrival order.

The [host](host.ddp) publishes the step number, clicked id (zero otherwise), key or action, Shift and Command/Control in `event`.
A button can supply its own action name with `data-action`.
The separate `click` output is the clicked id or zero.
Bind `focus` to follow the focused node, or `pointer` and `bounds` to follow motion and pane size as in [Catch me](projects/catch/catch.ddp).
HTML panes share these host inputs.

A selected element can use `data-edit` to designate an input by node id.
Double-click or press F2 to edit, or type to replace.
The browser manages the draft until Enter, Tab or loss of focus commits it.
Escape cancels.
A committed value appears in `host::fields` at (0, 0).
Pasting plain text outside an input supplies a rectangle of fields indexed by row and column, split at newlines and tabs.

### Spreadsheet

Try changing B4 from 2 to 4.
E4 changes from 1,440 to 2,880 and the total in E11 changes too.
Select E4 to see the cells it reads and the ones that read it.
Select a reference to follow it.

* [Navigation](projects/sheet/navigation.ddp) maintains the selection and supplies the address of the edit before moving the selection.
* [Edits](projects/sheet/edits.ddp) maintains the nonempty cells and the undo and redo stacks.
* [Parse](projects/sheet/parse.ddp) turns changed text into literals and binary operations.
  It accepts arithmetic, percentages, cell references, and SUM, AVERAGE, MIN and MAX with ranges.
  Decimal conversion uses floating-point arithmetic and can round long literals.
  Formulas have a limit of 64 pending operators and 4096 tokens or expanded instructions.
* [Sheet](projects/sheet/sheet.ddp) evaluates the expression trees and traces dependencies.
  Empty cells count as zero and arithmetic on text gives a value error.
* [View](projects/sheet/view.ddp) produces the table, formula bar, toolbar and dependency links.

To see the parser at work, show `parse::operations` below the spreadsheet.
Each row gives a result id and its owning cell, opcode and two operands.
Positive ids refer to cells and negative ids refer to intermediate results.
Changing B4 from 2 to 4 changes a literal.
The operations for E4 stay the same.

## Scenes in 3D

A scene is one output, whose rows are `(mesh, part)`, with a number for each mesh.
A mesh's number can be any `int`, such as a hash, and is kept exactly.
The page knows it by its shape, so declare the parts in this order:

```ddp
type P = (int, int, int);
enum Part = Triangle (P, P, P, P) | Instance (P, (P, P, P), P) | Camera (P, P, int, P);
feed parts : (int, Part);
output scene = parts;
```

Each number in a part can be an `int` or a `float`, and is drawn as a 32-bit float.
A color is three numbers from 0 to 255 either way.

| Part | Holds | Means |
|---|---|---|
| `Triangle` | three corners, and a color | a triangle of the mesh |
| `Instance` | a place, three axes, and a color | the whole mesh, drawn once: its corner `(a, b, c)` goes to `place + a * axis0 + b * axis1 + c * axis2` |
| `Camera` | the eye, a target, an angle, and a color | what is seen: from the eye toward the target, the angle in degrees from the bottom of the picture to the top, and the color behind everything |

The rest of the conventions are these:

- `x` goes right, `y` goes up, and `z` comes toward a viewer who looks along `-z`. Lengths have no unit.
- A mesh with no instance is not drawn, and the axes `(1, 0, 0)`, `(0, 1, 0)` and `(0, 0, 1)` draw it as it is.
- The colors of a triangle and of an instance are multiplied, as shares of 255. White leaves the other as it is.
- A triangle has two sides and any order of corners, and is lit from above by one light that does not move.
- A scene needs exactly one camera, under any mesh number, with its eye and target apart. The page says so if there are more or none.
- Nothing nearer to the eye than a hundredth of the way to the target is drawn. There is no farthest distance.
- Where triangles are equally far from the eye, as when two coincide, which one is seen is unspecified. It may change after seeking, even back to the same step.
- A row that is present is drawn once, whatever its count, and a row with a negative count is not drawn.

There are no keys for triangles or instances beyond the mesh, as a row that changes is one row gone and another in its place.
To share corners between triangles, keep them in a collection of your own and bring them together for each triangle, as [`models`](projects/herd/models.ddp) does with its grids.

These rows in the `inputs` tab are a whole scene, for a program `main` with the four lines above:

```
0 main.parts + (0, Triangle((-1, 0, 0), (1, 0, 0), (0, 2, 0), (255, 160, 60)))
0 main.parts + (0, Instance((0, 0, 0), ((1, 0, 0), (0, 1, 0), (0, 0, 1)), (255, 255, 255)))
0 main.parts + (0, Camera((2, 2, 6), (0, 1, 0), 40, (20, 30, 50)))
```

The herd's project is a larger one: [`models`](projects/herd/models.ddp) makes the meshes, [`valley`](projects/herd/valley.ddp) and [`herd`](projects/herd/herd.ddp) place them, and [`view`](projects/herd/view.ddp) adds the camera, which the mouse turns.

`scene.js` draws scenes with WebGPU, and knows nothing of any project.
Triangles and instances stay on the GPU from step to step, and the page sends only the rows that differ from those it last drew, in either direction of time and also after a program changes.
Moving only the camera sends 80 bytes, which hold the new view, and no triangles or instances.
The line under the picture says how many bytes of triangles and instances the last drawing sent.
Each mesh has two buffers and one draw call, so prefer a few meshes with many instances to many meshes.
A buffer doubles when it is full, and WebGPU's usual limit of 128 MiB allows 2,097,152 triangles and as many instances for each mesh.

Where WebGPU is not available, or the browser takes it away, the page shows the scene as rows, and everything else works.
Browsers offer WebGPU only to pages from `https` or `localhost`.
`test.mjs` checks what is sent against a stand-in for the GPU, and does not draw, so look at the herd in a browser after a change to `scene.js`.

## Time

By default steps advance at a steady rate, whether or not anything is fed, so a program with a root `var` and `set` runs on its own.
Playing keeps one instance of DDIR and feeds it.

The page records what it observed at each step.
Playing past the last step records, and playing over old steps replays them.
A press on a picture adds to the step on show, even an old one, and the later steps are run again.
Reloading the page or pressing Rewind starts a new recording.

Projects marked `interactive` start paused.
Each HTML interaction advances one step and Play replays up to the end of the recording.
Clock-driven projects keep playing through live HTML interactions.
An interaction that arrives while the worker is computing a new step follows that step.

When viewing the past, pointer motion and resizing leave the recording alone.
Returning to the last step records the current pane size if it differs from the last recorded size.
An explicit interaction such as a click or edit pauses playback, inserts a step after the displayed one and shifts subsequent recorded interactions along.
The inputs tab still uses absolute step numbers.
Program text and the inputs tab survive reloads.
Interactions, including spreadsheet edits, last only for the current recording.

Changing a program, or a step already done, starts a new instance and runs everything again from step 0.
The new one is shown once it reaches the step on show, so a program with a mistake leaves the last good one running.
