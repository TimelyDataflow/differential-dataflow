# Write your own summary

`min`, `collect`, `count` and `distinct` are short forms of `reduce`.
It hands your code a key and the list of that key's values, each with its count, in order.
You give back a list of results, each with a count.

With `limit 2`, your code sees only the first two values.

Two more pieces: `let x = … in …` names a value inside a step, and `enlist` makes a list of one item.

```program
-- Rows are (store, dollars).
let sales = input "sales" : (int, int);

-- The two smallest sales of each store. Each value v comes with its count n.
output "smallest_two" = sales
    | reduce(limit 2, (store, vals) -> vals map ((v, n) -> (v, 1)));
```

```rows
sales (1, 40)
sales (1, 95)
sales (1, 60)
sales (1, 10)
sales (2, 15)
```

```settings
check: spread
```

## Task

Add an output `"spread"` with each store's largest sale minus its smallest.

## Hint

Drop the counts with `let xs = vals map ((v, n) -> v) in …`.
Then `xs fold_max` and `xs fold_min` give the two ends, and the result is `(difference, 1) enlist`.

```solution
let sales = input "sales" : (int, int);

output "smallest_two" = sales
    | reduce(limit 2, (store, vals) -> vals map ((v, n) -> (v, 1)));

output "spread" = sales
    | reduce((store, vals) ->
        let xs = vals map ((v, n) -> v) in
        ((xs fold_max, xs fold_min) sub, 1) enlist);
```

```extra
sales (1, -5)
sales 2 * (1, 9)
sales (2, 4)
```
