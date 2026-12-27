# When it happened, and when you knew

Your bank sends a report with the payments of days 0, 1 and 2.
Later reports correct it: a payment on day 1 was smaller, and one on day 0 was missed.
Now there are two times, when something happened and which report told you.
DDIR can run a program on both at once.
Times are then pairs, `(report, day)`.

The grid has a square for each pair.
Click one to ask: *going by this report, what was the balance on that day?* The answer counts the log rows in the shaded squares, above and to the left.
Some pairs, such as (0, 1) and (1, 0), are not in any order, and DDIR does not need them to be.

The program says nothing about any of this.
A correction is a row like any other.

```program
let payments = input "payments" : (int, int);   -- account -> dollars

output "balance" = payments | scale | count;
```

```log
(0, 0) payments + (1, 100)
(0, 1) payments + (1, 50)
(0, 2) payments + (2, 70)
-- report 1: that payment was 20, not 50
(1, 1) payments - (1, 50)
(1, 1) payments + (1, 20)
-- report 2: a payment we missed
(2, 0) payments + (2, 30)
```

```settings
last: 3, 3
show: 1, 1
check: corrections
```

## Task

Add an output `"corrections"` with rows `(account, dollars)` for every row that came in after report 0.

## Hint

After `lift`, a row is `(account, (dollars, (report, day)))`.
Filter on the report, then drop the time.

```solution
let payments = input "payments" : (int, int);

output "balance" = payments | scale | count;

output "corrections" = payments | lift
    | filter((_, (_, (report, day))) -> (report, 0) gt)
    | map((account, (dollars, _)) -> (account, dollars));
```

```extra
(0, 1) payments + (1, 1)
(1, 1) payments + (1, 2)
(2, 1) payments + (1, 3)
(3, 1) payments - (1, 3)
```
