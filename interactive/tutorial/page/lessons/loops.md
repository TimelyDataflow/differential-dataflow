# Repeat until nothing changes

Some questions need repetition: whom can I reach, by any number of links?
In a `loop`, a `var` starts empty.
In each round its `set` line computes it again from the last round, until a round changes nothing.
The result is read from outside with `::`.

Places 2, 3 and 4 link in a circle.
The search goes around once and finds nothing new, so it stops.
That is the work of `distinct`.
Without it, the count of each place on the circle would grow in every round.

A loop that never settles never finishes.
This page gives up on it after a few seconds.
Take out `| distinct` to see that happen.

```program
let links  = input "links"  : (int, int);   -- from -> to
let starts = input "starts" : (int, ());

let search = loop {
    var seen : (int, ());
    let next = seen | join(links, (from, ((), to)) -> (to, ()));
    set seen = starts + next | distinct;
};

output "reached" = search::seen;
```

```rows
starts (1, ())
links (1, 2)
links (2, 3)
links (3, 4)
links (4, 2)
links (6, 1)
```

## Task

Let the search follow each link in both directions.

## Hint

Before the loop, add the reversed links: `links + (links | map((a, b) -> (b, a)))`.
Then join with that.

```solution
let links  = input "links"  : (int, int);
let starts = input "starts" : (int, ());

let both = links + (links | map((a, b) -> (b, a)));

let search = loop {
    var seen : (int, ());
    let next = seen | join(both, (from, ((), to)) -> (to, ()));
    set seen = starts + next | distinct;
};

output "reached" = search::seen;
```

```extra
starts (9, ())
links (8, 9)
links (7, 8)
```
