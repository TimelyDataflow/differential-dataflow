# Rows that expire

`lift` reads a row's time, and `delay` moves a row to a later one.
Together they make a row leave by itself: send a copy into the future, and subtract it there.

The answers at times 3 and 5 change although nothing arrives then.
No clock ticks inside the program, and no scan looks for old rows.
The removals were scheduled when each row arrived.

This works because the log only adds rows.
If a row were taken back early, its scheduled removal would still come, and its count would go below zero.

The double brackets in `(_, (_, (t)))` matter.
A time is a list of parts, and here it has one part.
`((t, 3) add)` builds a time again.

```program
let events = input "events" : (int, ());   -- a sensor that fired

-- A copy of each row, three steps later.
let expired = events | lift | delay((_, (_, (t))) -> ((t, 3) add)) | map((sensor, _) -> (sensor, ()));

let recent = events - expired;
output "last_three_steps" = recent | map((sensor, _) -> sensor) | count;
```

```log
0 events + (1, ())
1 events + (1, ())
2 events + (1, ())
2 events + (2, ())
4 events + (2, ())
```

```settings
last: 8
show: 3
```

## Task

Now watch for something that did *not* happen.
Replace the program: read `"sent"` and `"paid"`, both `(int, ())` with an invoice number as the key, and output `"overdue"`, the invoices still unpaid two steps after they were sent.

```task-log
0 sent + (70, ())
0 sent + (71, ())
1 paid + (70, ())
3 sent + (72, ())
4 paid + (71, ())
```

## Hint

Make `due`, a copy of `sent` two steps later.
Then keep the rows of `due` with no match in `paid`.

```solution
let sent = input "sent" : (int, ());
let paid = input "paid" : (int, ());

let due = sent | lift | delay((_, (_, (t))) -> ((t, 2) add)) | map((invoice, _) -> (invoice, ()));
output "overdue" = due(invoice, _) * !paid(invoice, _) |- (invoice, ());
```

```extra
0 sent + (1, ())
2 paid + (1, ())
3 sent + (2, ())
6 paid + (2, ())
```
