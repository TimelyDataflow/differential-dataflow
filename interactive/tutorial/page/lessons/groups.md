# One answer per key

`min` gathers the rows that share a key and keeps the least value for each key.
`collect` makes a list of the values instead.

`count` looks at whole rows.
It gives each row `x` once, as `(x, n)`, where `n` is how many there are.
To count the sales of each store, first keep only the store.
`distinct` gives each row once, without the number.

`scale` goes the other way: it turns a row `(x, n)` into `n` copies of `x`.
A sale of 40 at store 1 becomes 40 copies of store 1, so `scale` and then `count` give a total.
DDIR does not write the copies out.
It keeps one row, with 40 as its count.

A store with no sales has no answer.
Store 3 sold nothing, so it gets no row, not even a zero.

```program
-- Rows are (store, dollars).
let sales = input "sales" : (int, int);

output "total"    = sales | scale | count;
output "orders"   = sales | map((store, _) -> store) | count;
output "cheapest" = sales | min;
```

```rows
sales (1, 40)
sales (1, 95)
sales (2, 15)
sales (2, 30)
```

```settings
check: largest
```

## Task

There is no `max`.
Add an output `"largest"` with each store's largest sale.

## Hint

The largest value is the least one after you flip the signs.
`dollars neg` is minus dollars.

```solution
let sales = input "sales" : (int, int);

output "total"    = sales | scale | count;
output "orders"   = sales | map((store, _) -> store) | count;
output "cheapest" = sales | min;

output "largest" = sales
    | map((store, dollars) -> (store, dollars neg))
    | min
    | map((store, flipped) -> (store, flipped neg));
```

```extra
sales (1, 5)
sales (1, 9)
sales (3, -2)
```
