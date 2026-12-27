# Every history of a loop

This is the program from the lesson on loops, letter for letter.
With two times it answers for every pair: going by this report, what could be reached on that day?

Report 1 says that the link from 2 to 3 closed on day 1.
The answers going by report 0 stand as they were.
The corrected history sits below them.

Inside the loop, each change now has three times: two from the log, and the round.
DDIR does not treat any number of them as special, so you can have three kinds of time outside and loops within loops.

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
(0, 0) starts + (1, ())
(0, 0) links + (1, 2)
(0, 0) links + (2, 3)
(0, 1) links + (3, 4)
(0, 2) links + (4, 5)
-- report 1: this one closed on day 1
(1, 1) links - (2, 3)
-- report 2: a link we missed
(2, 2) links + (1, 4)
```

```settings
last: 3, 3
show: 1, 2
```

## Task

Let every change to a link take effect one day later, whichever report it came in.

## Hint

Use `lift` and `delay` as in "Rows that expire", on the second part of the time only: `delay((_, (_, (report, day))) -> (report, (day, 1) add))`.
This time there is nothing to subtract.

```solution
let links  = input "links"  : (int, int);
let starts = input "starts" : (int, ());

let open = links | lift
    | delay((_, (_, (report, day))) -> (report, (day, 1) add))
    | map((from, (to, _)) -> (from, to));

let search = loop {
    var seen : (int, ());
    let next = seen | join(open, (from, ((), to)) -> (to, ()));
    set seen = starts + next | distinct;
};

output "reached" = search::seen;
```

```extra
(0, 0) starts + (1, ())
(0, 0) links + (1, 2)
(1, 1) links + (2, 3)
(2, 1) links - (1, 2)
```
