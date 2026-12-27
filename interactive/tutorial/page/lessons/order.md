# Do the promising work first

The loop in the last lesson wasted effort.
It passed on a distance of 9 that was soon replaced.
`delay` holds a row back to a later time.
Give it a time with one part per level, `(0, round)`, and the row waits for that round.

The answer stays the same.
The output `"steps"` counts the changes the loop made on the way: here every short hop improves on a long one, and each improvement is passed along again.

On large graphs this can decide whether a program is usable.
It can also make some later edits slower.

```program
let links  = input "links"  : (int, (int, int));   -- from -> (to, length)
let starts = input "starts" : (int, ());

let search = loop {
    let longer = dist | join(links, (from, (d, (to, length))) -> (to, (d, length) add));
    set dist = (starts | map((place, _) -> (place, 0))) + longer | min;
    let changes = dist | lift | map((place, (d, time)) -> (place, d, time)) | distinct;
};

output "dist"  = search::dist;
output "steps" = search::changes | map(_ -> "changes in the loop") | count;
```

```log
0 starts + (1, ())
0 links + (1, (2, 1))
0 links + (2, (3, 1))
0 links + (3, (4, 1))
0 links + (4, (5, 1))
0 links + (1, (3, 10))
0 links + (1, (4, 20))
0 links + (1, (5, 30))
0 links + (5, (6, 1))
0 links + (6, (7, 1))
```

```settings
last: 1
show: 0
```

## Task

Hold each proposed distance `d` back to round `d`, so that short distances go first.
The number of changes should drop.

## Hint

Add a step to the end of `longer`: `| delay((_, d) -> (0, d))`.
The 0 leaves the outside time alone.

```solution
let links  = input "links"  : (int, (int, int));
let starts = input "starts" : (int, ());

let search = loop {
    let longer = dist
        | join(links, (from, (d, (to, length))) -> (to, (d, length) add))
        | delay((_, d) -> (0, d));
    set dist = (starts | map((place, _) -> (place, 0))) + longer | min;
    let changes = dist | lift | map((place, (d, time)) -> (place, d, time)) | distinct;
};

output "dist"  = search::dist;
output "steps" = search::changes | map(_ -> "changes in the loop") | count;
```

```extra
0 starts + (1, ())
0 links + (1, (2, 1))
0 links + (2, (3, 1))
0 links + (1, (3, 5))
```
