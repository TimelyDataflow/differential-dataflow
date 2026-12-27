# Write your own program

This page is yours: name your own inputs, and give their rows any shape you like.
For example, `let visits = input "visits" : (int, int);` makes an input called `visits`.
Then the line `0 visits + (1, 3)` in the log gives it a row at time 0.

There is a program here to start from, which you can change, or delete and write your own.
It finds bank cards to put on hold: those reported stolen, and any linked to a card on hold.
Then it adds up the spending on those cards at each store.
You cannot break anything, and your browser remembers what you write.

Choose one or two kinds of time, and how far to run.

```program
let purchases = input "purchases" : (int, (int, int));  -- card -> (store, dollars)
let links     = input "links"     : (int, int);         -- card -> linked card
let reports   = input "reports"   : (int, ());          -- cards reported stolen

let linked = links + (links | map((a, b) -> (b, a)));   -- a link works both ways

let spread = loop {
    var held : (int, ());
    let caught = held | join(linked, (_card, ((), other)) -> (other, ()));
    set held = reports + caught | distinct;
};

let risky = purchases
    | join(spread::held, (_card, ((store, dollars), ())) -> (store, dollars));

output "held"    = spread::held;
output "at_risk" = risky | scale | count;
```

```log
0 purchases + (1, (10, 40))
0 purchases + (2, (11, 60))
0 purchases + (3, (11, 25))
0 links + (1, 2)
0 links + (2, 3)
1 reports + (1, ())
2 purchases + (3, (10, 100))
3 reports + (3, ())
4 reports - (1, ())
5 links - (2, 3)
```

```settings
last: 6
free: yes
```
