# What DDIR has to remember

These are three summaries from the lessons on aggregation: a total, a count, and a least value.
When a group changes, DDIR removes the group's old answer and adds the new one.
Groups that did not change say nothing.

At time 3 store 2's cheapest sale is taken back, and the next cheapest takes its place.
DDIR can only do that because it kept the other sales.
So `reduce` and its short forms keep their input, arranged by key, and `join` keeps both of its inputs.

Not every step costs that much.
`map`, `filter`, `flatmap` and `scale` keep nothing.
The two uses of `count` here read rows that hold only the store, so they need one entry for each store and not one for each sale.

```program
-- Rows are (store, dollars).
let sales = input "sales" : (int, int);

output "total"    = sales | scale | count;
output "orders"   = sales | map((store, _) -> store) | count;
output "cheapest" = sales | min;
```

```log
0 sales + (1, 40)
0 sales + (2, 15)
0 sales + (2, 30)
1 sales + (1, 95)
3 sales - (2, 15)
```

```settings
last: 5
show: 3
```

## Task

Change the log again.
At time 4, the sale of 95 at store 1 turns out to have been 60.
Which answers change?

## Hint

There is no line for an edit.
Remove the old row and add the new one, both at time 4.

```solution-log
0 sales + (1, 40)
0 sales + (2, 15)
0 sales + (2, 30)
1 sales + (1, 95)
3 sales - (2, 15)
4 sales - (1, 95)
4 sales + (1, 60)
```
