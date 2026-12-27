# Remember the last step

Use `var` outside any loop, and its rounds are the steps of the log itself.
The variable holds what its `set` line gave one step earlier.
So `set before = price;` makes `before` yesterday's prices.

That lets a program talk about change.
`price - before` holds only what is new in this step, with a count of -1 on what just left.
One step later it is empty again.

```program
let price = input "price" : (int, int);   -- item -> price

var before : (int, int);
set before = price;

output "before"      = before;
output "this_change" = price - before;
```

```log
0 price + (1, 20)
0 price + (2, 8)
2 price - (1, 20)
2 price + (1, 25)
4 price - (2, 8)
4 price + (2, 5)
```

```settings
last: 6
show: 2
check: raised
```

## Task

Add an output `"raised"` with rows `(item, increase)`, present only in the step when an item's price went up.

## Hint

Match `price(item, now)` with `before(item, old)`.
Then `@gt(now, old)` tests and `@sub(now, old, up)` computes.

```solution
let price = input "price" : (int, int);

var before : (int, int);
set before = price;

output "before"      = before;
output "this_change" = price - before;

output "raised" = price(item, now)
                * before(item, old)
                * @gt(now, old)
                * @sub(now, old, up)
                |- (item, up);
```

```extra
0 price + (1, 1)
1 price - (1, 1)
1 price + (1, 4)
2 price - (1, 4)
2 price + (1, 2)
```
