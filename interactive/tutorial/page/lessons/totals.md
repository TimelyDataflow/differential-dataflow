# Add up numbers

`count` adds up a 1 for each row.
To add up another number, put `scale` in front of it.

`scale` takes rows `(x, n)`, and makes each one count as `n` of `x`.
Then `count` adds up those numbers instead of ones.
A sale of 40 at store 1 adds 40 to store 1.

The two outputs differ only in what each sale adds: 1 for `"orders"`, and its dollars for `"total"`.

```program
-- Rows are (store, dollars).
let sales = input "sales" : (int, int);

output "orders" = sales | map((store, _) -> store) | count;
output "total"  = sales | scale | count;
```

```rows
sales (1, 40)
sales (1, 95)
sales (2, 15)
sales (2, 30)
```

```settings
check: overall
```

## Task

Add an output `"overall"` with one row, `((), total)`, for all the stores together.

## Hint

Sales are added together when `scale` leaves them with the same row.
Give every sale the same one: map it to `((), dollars)` first.

```solution
let sales = input "sales" : (int, int);

output "orders" = sales | map((store, _) -> store) | count;
output "total"  = sales | scale | count;

output "overall" = sales | map((_, dollars) -> ((), dollars)) | scale | count;
```

```extra
sales (1, 5)
sales 2 * (1, 9)
sales (3, 2)
```
