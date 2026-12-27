# Count rows

`count` gives each different row once, with the number of times it is there.
A row `x` that is there twice becomes `(x, 2)`.

It looks at the whole row, so `"repeats"` counts equal sales: the same store and the same dollars.
To count something else, `map` to it first.
For the number of sales at each store, keep only the store.

A store with no sales has no row to count.
Store 3 sold nothing, so it gets no answer, not even a zero.

```program
-- Rows are (store, dollars).
let sales = input "sales" : (int, int);

output "repeats" = sales | count;
output "orders"  = sales | map((store, _) -> store) | count;
```

```rows
sales (1, 40)
sales (1, 40)
sales (1, 95)
sales (2, 15)
```

```settings
check: stores
```

## Task

`distinct` also gives each different row once, but without the number.
Add an output `"stores"` with one row `(store, ())` for each store that sold something.

## Hint

The rows of an output are pairs, and `()` stands in for a value you do not need.
Map each sale to `(store, ())` first, and then remove the repeats.

```solution
let sales = input "sales" : (int, int);

output "repeats" = sales | count;
output "orders"  = sales | map((store, _) -> store) | count;

output "stores" = sales | map((store, _) -> (store, ())) | distinct;
```

```extra
sales 2 * (5, 1)
sales (5, 3)
sales (6, 1)
```
