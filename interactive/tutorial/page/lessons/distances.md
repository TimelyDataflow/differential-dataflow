# Shortest distances

Keep the least value per key in a loop, and you have shortest distances.
A start is at distance 0, and each link adds its length.

Place 3 has a direct link of length 9, but the way through 2 is only 5 long.
The loop finds the direct link first, and a later round replaces it.

There is no `var` line here.
When the `set` line is enough to work out the shape, you can leave it out.

```program
let links  = input "links"  : (int, (int, int));   -- from -> (to, length)
let starts = input "starts" : (int, ());

let search = loop {
    let longer = dist | join(links, (from, (d, (to, length))) -> (to, (d, length) add));
    set dist = (starts | map((place, _) -> (place, 0))) + longer | min;
};

output "dist" = search::dist;
```

```rows
starts (1, ())
links (1, (3, 9))
links (1, (2, 2))
links (2, (3, 3))
links (3, (4, 1))
```

```settings
check: dist
```

## Task

Count links and not lengths: make `dist` the least number of links from a start.

## Hint

Every link should add 1.

```solution
let links  = input "links"  : (int, (int, int));
let starts = input "starts" : (int, ());

let search = loop {
    let longer = dist | join(links, (from, (d, (to, length))) -> (to, (d, 1) add));
    set dist = (starts | map((place, _) -> (place, 0))) + longer | min;
};

output "dist" = search::dist;
```

```extra
starts (1, ())
links (1, (2, 5))
links (2, (3, 5))
links (1, (3, 50))
```
