# A loop inside a loop

Which links lie on a circle, so that you can follow them and come back?
This program finds out with two small loops inside a big one.

Each small loop gives every place the smallest number that can reach it.
If the two ends of a link get different numbers, the link is on no circle, and the big loop drops it.
The second small loop does the same with the links reversed.
The big loop repeats until no more links drop out.

Places 1, 2 and 3 form one circle, and 4 and 5 another.
The link between them, from 3 to 4, drops out.

```program
let links = input "links" : (int, int);   -- from -> to

-- Keep the links whose two ends are reached by the same smallest place, then turn them around.
func same_label {
    input links : (int, int);    -- the links to test
    input along : (int, int);    -- the links to follow
    let spread = loop {
        let start = links | map((_, to) -> (to, to));
        set label = start + (label | join(along, (_, (l, to)) -> (to, l))) | min;
    };
    let from_end = links | join(spread::label, (from, (to, l)) -> (to, (from, l)));
    let both     = from_end | join(spread::label, (to, ((from, l), m)) -> (to, (from, l, m)));
    output turned = both | filter((to, (from, l, m)) -> (l, m) eq) | map((to, (from, _, _)) -> (to, from));
}

let trimming = loop {
    let kept = links + dropped;
    let there = call same_label { links = links, along = kept };
    let back  = call same_label { links = links | map((a, b) -> (b, a)), along = there::turned };
    set dropped = back::turned - links;
};

output "on_a_circle" = trimming::kept;
```

```rows
links (1, 2)
links (2, 3)
links (3, 1)
links (3, 4)
links (4, 5)
links (5, 4)
```

```settings
check: one_way
```

## Task

Add an output `"one_way"` with the links that are on no circle.

## Hint

Subtract one collection from another with `-`.

```solution
let links = input "links" : (int, int);   -- from -> to

-- Keep the links whose two ends are reached by the same smallest place, then turn them around.
func same_label {
    input links : (int, int);    -- the links to test
    input along : (int, int);    -- the links to follow
    let spread = loop {
        let start = links | map((_, to) -> (to, to));
        set label = start + (label | join(along, (_, (l, to)) -> (to, l))) | min;
    };
    let from_end = links | join(spread::label, (from, (to, l)) -> (to, (from, l)));
    let both     = from_end | join(spread::label, (to, ((from, l), m)) -> (to, (from, l, m)));
    output turned = both | filter((to, (from, l, m)) -> (l, m) eq) | map((to, (from, _, _)) -> (to, from));
}

let trimming = loop {
    let kept = links + dropped;
    let there = call same_label { links = links, along = kept };
    let back  = call same_label { links = links | map((a, b) -> (b, a)), along = there::turned };
    set dropped = back::turned - links;
};

output "on_a_circle" = trimming::kept;

output "one_way" = links - trimming::kept;
```

```extra
links (1, 2)
links (2, 1)
links (2, 3)
links (3, 4)
```
