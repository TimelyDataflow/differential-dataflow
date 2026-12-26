# A loop that takes things back

This is the program from "Repeat until nothing changes", on a log.
Adding a link is the easy case: the search carries on from there.

The hard part is taking things back.
Places 2, 3 and 4 link in a circle, and at time 2 the way into the circle is removed.
Place 2 still has a link from 4, which has a link from 3, which has a link from 2.
Follow the rule carelessly and they keep each other in.
DDIR remembers the round in which each row appeared, so the whole circle leaves.

The answer at each time is still the one you would get by starting over with the rows of that time.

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

```log
0 starts + (1, ())
0 links + (1, 2)
0 links + (2, 3)
0 links + (3, 4)
0 links + (4, 2)
1 links + (4, 5)
2 links - (1, 2)
3 links + (1, 5)
```

```settings
last: 4
show: 2
check: cut_off
```

## Task

Add an output `"cut_off"` with a row `(place, ())` for each place that has a link going out but cannot be reached.

## Hint

Get the places with `links | map((from, _) -> (from, ())) | distinct`.
Give `search::seen` a name with `let`, and use it in a rule with `!`.

```solution
let links  = input "links"  : (int, int);   -- from -> to
let starts = input "starts" : (int, ());

let search = loop {
    var seen : (int, ());
    let next = seen | join(links, (from, ((), to)) -> (to, ()));
    set seen = starts + next | distinct;
};

output "reached" = search::seen;

let seen   = search::seen;
let places = links | map((from, _) -> (from, ())) | distinct;
output "cut_off" = places(p, _) * !seen(p, _) |- (p, ());
```

```extra
0 starts + (1, ())
0 links + (2, 3)
1 links + (1, 2)
2 links - (1, 2)
3 links - (2, 3)
```
