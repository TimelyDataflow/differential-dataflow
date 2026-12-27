# Write your own program

Everything here runs in your browser, so nothing can break.
Change the program and the log below as you like.
The program that is there now combines a rule, a loop, a join and a sum.
A card is on hold if it was reported stolen or is linked to a card on hold, and we want the spending on held cards at each store.

Choose one or two times, and how far the log should run.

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
