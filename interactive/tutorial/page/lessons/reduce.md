# Write your own summary

We started with `count`, and went two ways from there.
With `scale` we added up other numbers.
With `min` we picked out a value.
`reduce` does both: for each key it lists the values, in order, and beside each one its count, added up.

The output `"seen"` shows that list for each store.
Store 1 sold for 40 twice, so its list has `(40, 2)`.

Your code gets the key and that list, and gives back a list of answers, each with a count.
For a single answer, `enlist` makes a list of one.
With `limit 2`, your code sees only the first two values.

`min`, `count` and `distinct` are short forms of `reduce`.
So is `collect`, which makes a list of a key's values.

```program
-- Rows are (store, dollars).
let sales = input "sales" : (int, int);

-- What `reduce` sees: the whole list, given back as one answer.
output "seen" = sales
    | reduce((store, vals) -> (vals, 1) enlist);

-- The two smallest sales of each store.
output "smallest_two" = sales
    | reduce(limit 2, (store, vals) -> vals map ((v, n) -> (v, 1)));
```

```rows
sales (1, 40)
sales (1, 40)
sales (1, 95)
sales (1, 10)
sales (2, 15)
```

```settings
check: total
```

## Task

Work out each store's total here, without `scale`.
Add an output `"total"` that uses both halves of the list: each value, times its count, all added up.

## Hint

`vals map ((v, n) -> (v, n) mul)` gives the products, and `fold_add` adds up a list.
Put a count of 1 beside the answer, and `enlist` it.

```solution
let sales = input "sales" : (int, int);

-- What `reduce` sees: the whole list, given back as one answer.
output "seen" = sales
    | reduce((store, vals) -> (vals, 1) enlist);

-- The two smallest sales of each store.
output "smallest_two" = sales
    | reduce(limit 2, (store, vals) -> vals map ((v, n) -> (v, 1)));

output "total" = sales
    | reduce((store, vals) -> (vals map ((v, n) -> (v, n) mul) fold_add, 1) enlist);
```

```extra
sales (1, -5)
sales 2 * (1, 9)
sales (2, 4)
```
