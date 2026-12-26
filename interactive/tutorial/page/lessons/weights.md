# Put numbers in the counts

A count can have more than one part.
`scale` takes a row and a number, and multiplies the number into the row's count.
Give it several numbers in brackets, and the count has that many parts.
Rows that then look the same are added together, so DDIR keeps one entry per store and not every sale.

Here each sale has the weight `(1, dollars)`.
The two parts add up separately, which gives the number of sales and their total together.
`reduce` then reads the weights back as ordinary values.

Store 2 has three sales.
Their weights add up to `(3, 91)`.

```program
-- Rows are (store, dollars).
let sales = input "sales" : (int, int);

let tallies = sales
    | map((store, dollars) -> ((store, ()), (1, dollars)))
    | scale;                                       -- the weight is now (1, dollars)

output "count_and_sum" = tallies | reduce((store, vals) -> vals map ((_, weight) -> (weight, 1)));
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

Name the output with `let`, then map `(store, (count, total))` to `(store, (total, count) div)`.

```solution
let sales = input "sales" : (int, int);

let tallies = sales
    | map((store, dollars) -> ((store, ()), (1, dollars)))
    | scale;

let both = tallies | reduce((store, vals) -> vals map ((_, weight) -> (weight, 1)));
output "count_and_sum" = both;
output "average" = both | map((store, (count, total)) -> (store, (total, count) div));
```

```extra
sales (1, 3)
sales (1, 4)
sales (7, 5)
```
