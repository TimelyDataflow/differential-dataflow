# Add up several at once

An average needs two numbers added up: the dollars, and how many sales there were.
`scale` takes both, if you put them in brackets.

Each sale becomes `(store, (dollars, 1))`.
It adds its dollars to the first sum, and 1 to the second.
Then `count` gives both sums for each store, side by side.
Store 2 has three sales, for 91 dollars in all, so its row is `(2, (91, 3))`.

```program
-- Rows are (store, dollars).
let sales = input "sales" : (int, int);

output "sums" = sales
    | map((store, dollars) -> (store, (dollars, 1)))
    | scale
    | count;
```

```rows
sales (1, 10)
sales (1, 50)
sales (2, 20)
sales (2, 40)
sales (2, 31)
```

```settings
check: average
```

## Task

Add an output `"average"` with each store's average sale, rounded down.

## Hint

Name the sums with `let`, so that you can use them twice.
Then map `(store, (total, n))` to `(store, (total, n) div)`.

```solution
let sales = input "sales" : (int, int);

let sums = sales
    | map((store, dollars) -> (store, (dollars, 1)))
    | scale
    | count;

output "sums"    = sums;
output "average" = sums | map((store, (total, n)) -> (store, (total, n) div));
```

```extra
sales (1, 3)
sales (1, 4)
sales (7, 5)
```
