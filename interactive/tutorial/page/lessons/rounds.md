# See the rounds

Time is more than the number in the log.
Inside a loop every change also has a round.
This is the program for shortest distances again, with one line more.
`lift` copies a row's time into its value, so the output `"found"` shows the outside time and the round of every change.

Place 3 was first found at distance 9, over the direct link.
One round later the way through 2 replaced it.
The count of -1 marks the round when the old distance left.

```program
let links  = input "links"  : (int, (int, int));   -- from -> (to, length)
let starts = input "starts" : (int, ());

let search = loop {
    let longer = dist | join(links, (from, (d, (to, length))) -> (to, (d, length) add));
    set dist = (starts | map((place, _) -> (place, 0))) + longer | min;
    let found = dist | lift;
};

output "dist"  = search::dist;
output "found" = search::found;    -- place -> (distance, (time, round))
```

```log
0 starts + (1, ())
0 links + (1, (3, 9))
0 links + (1, (2, 2))
0 links + (2, (3, 3))
0 links + (3, (4, 1))
1 links - (2, (3, 3))
```

```settings
last: 2
show: 0
check: rounds
```

## Task

Add an output `"rounds"` with rows `(place, (distance, round))`, without the outside time.

## Hint

A row of `found` is `(place, (distance, (time, round)))`.
One `map` takes it apart.

```solution
let links  = input "links"  : (int, (int, int));
let starts = input "starts" : (int, ());

let search = loop {
    let longer = dist | join(links, (from, (d, (to, length))) -> (to, (d, length) add));
    set dist = (starts | map((place, _) -> (place, 0))) + longer | min;
    let found = dist | lift;
};

output "dist"  = search::dist;
output "found" = search::found;

output "rounds" = search::found | map((place, (d, (time, round))) -> (place, (d, round)));
```

```extra
0 starts + (1, ())
0 links + (1, (2, 5))
0 links + (2, (3, 5))
1 links + (1, (3, 50))
2 links - (1, (3, 50))
```
