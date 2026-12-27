# One answer per key

Counts and totals only need adding, so they can live in the counts of the rows.
The least value is different.
If the cheapest sale is taken back, you have to look at the others to find the next one.

`min` does that: it gathers the rows that share a key, and keeps the least value for each key.

This is where a row must be a pair.
The key says which rows belong together, and the value is what `min` compares.
Store 1 has two sales, and gets one answer.

```program
-- Rows are (store, dollars).
let sales = input "sales" : (int, int);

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
