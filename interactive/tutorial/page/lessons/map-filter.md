# Change rows and choose rows

`map` turns each row into another.
`filter` keeps the rows that pass a test.
The `|` sends a collection into the next step, and `(pattern -> result)` says what to do with one row.

Inside a step, operations come *after* their arguments: `(a, b) add`, not `a + b`.
Comparisons are `eq ne lt le gt ge`, and arithmetic is `add sub mul div rem`.
A `filter` keeps a row when its result is not zero.

These steps look at one row at a time, and know nothing about the others.

```program
-- Rows are order -> (store, dollars).
let orders = input "orders" : (int, (int, int));

let large = orders | filter((order, (store, dollars)) -> (dollars, 30) ge);

output "by_store" = large | map((order, (store, dollars)) -> (store, dollars));
```

```rows
orders (100, (1, 40))
orders (101, (2, 15))
orders (102, (1, 95))
orders (103, (2, 30))
```

```settings
check: cents
```

## Task

Add an output `"cents"` with rows `(order, cents)`, for the orders of store 1 only.
A dollar is 100 cents.

## Hint

Filter with `(store, 1) eq`, then map to `(order, (dollars, 100) mul)`.

```solution
let orders = input "orders" : (int, (int, int));

let large = orders | filter((order, (store, dollars)) -> (dollars, 30) ge);

output "by_store" = large | map((order, (store, dollars)) -> (store, dollars));

output "cents" = orders
    | filter((order, (store, dollars)) -> (store, 1) eq)
    | map((order, (store, dollars)) -> (order, (dollars, 100) mul));
```

```extra
orders (1, (1, 3))
orders (2, (3, 3))
orders (3, (1, 50))
```
