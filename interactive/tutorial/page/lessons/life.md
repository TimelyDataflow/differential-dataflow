# A world that runs itself

A variable outside a loop can also feed on itself.
This is Conway's Game of Life.
The log places five cells at time 0 and then says nothing.
Each step computes the next board from the last one.

Every live cell sends one row to each square around it, itself included.
A square is alive next if it received three rows, or if it received four and was alive.
Click through the times, or press Play.

DDIR works only around the squares that change.
A part of the board that has gone still takes no more work.

```program
let place = input "place" : ((int, int), ());   -- a live cell at (x, y)

var placed : ((int, int), ());
set placed = place;

var board : ((int, int), ());
let now = board + place - placed | distinct;

let near = now
    | flatmap((cell, _) -> (cell, [(-1,-1), (0,-1), (1,-1), (-1,0), (0,0), (1,0), (-1,1), (0,1), (1,1)]) cap_list)
    | map(((x, y), (dx, dy)) -> ((x, dx) add, (y, dy) add))
    | count;

let three = near | filter((_, n) -> (n, 3) eq) | map((cell, _) -> (cell, ()));
let four  = near | filter((_, n) -> (n, 4) eq) | join(now, (cell, _) -> (cell, ()));
set board = three + four;

output "cells" = now;
```

```log
0 place + ((1, 0), ())
0 place + ((2, 1), ())
0 place + ((0, 2), ())
0 place + ((1, 2), ())
0 place + ((2, 2), ())
```

```settings
last: 32
show: 0
view: cells
```

## Task

The glider leaves the 8 by 8 board.
Make the board wrap around, so that it comes back on the other side.

## Hint

Add a `map` just before `count`.
For a coordinate `c`, `((c, 8) add, 8) rem` turns -1 into 7 and 8 into 0.

```solution
let place = input "place" : ((int, int), ());   -- a live cell at (x, y)

var placed : ((int, int), ());
set placed = place;

var board : ((int, int), ());
let now = board + place - placed | distinct;

let near = now
    | flatmap((cell, _) -> (cell, [(-1,-1), (0,-1), (1,-1), (-1,0), (0,0), (1,0), (-1,1), (0,1), (1,1)]) cap_list)
    | map(((x, y), (dx, dy)) -> ((x, dx) add, (y, dy) add))
    | map((x, y) -> (((x, 8) add, 8) rem, ((y, 8) add, 8) rem))
    | count;

let three = near | filter((_, n) -> (n, 3) eq) | map((cell, _) -> (cell, ()));
let four  = near | filter((_, n) -> (n, 4) eq) | join(now, (cell, _) -> (cell, ()));
set board = three + four;

output "cells" = now;
```

```extra
0 place + ((7, 7), ())
0 place + ((0, 7), ())
0 place + ((6, 7), ())
```
