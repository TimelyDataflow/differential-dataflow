# Rerun history after a correction

A variable outside a loop moves along the *last* time only.
With two times, that means it carries a value from one day to the next within one version of history.

Here fruit arrives, and half of the stock spoils each night.
Report 1 says that the delivery on day 0 was larger, so every later day changes too, because each day starts from the one before.
DDIR works out the corrected history and keeps the first version.

Click down a column to see how the view of one day changed.
Click along a row to follow one version of history.

```program
let deliveries = input "deliveries" : (int, int);   -- fruit -> boxes

var earlier : (int, int);
set earlier = deliveries;
let today = deliveries - earlier;       -- only what arrives on this day

var overnight : (int, int);
let stock = overnight + today | scale | count;
set overnight = stock | map((fruit, boxes) -> (fruit, (boxes, 2) div));

output "stock" = stock;
```

```log
(0, 0) deliveries + (1, 40)
(0, 2) deliveries + (1, 10)
-- report 1: 80 boxes, not 40
(1, 0) deliveries - (1, 40)
(1, 0) deliveries + (1, 80)
-- report 2: a delivery we missed
(2, 1) deliveries + (2, 16)
```

```settings
last: 3, 4
show: 1, 1
```

## Task

Sell up to 5 boxes of each fruit at the end of each day, before the rest is halved.
Stock never goes below zero.

## Hint

Sold down, the stock is `((boxes, 5) sub, 0) max`.
Halve that.

```solution
let deliveries = input "deliveries" : (int, int);

var earlier : (int, int);
set earlier = deliveries;
let today = deliveries - earlier;

var overnight : (int, int);
let stock = overnight + today | scale | count;
set overnight = stock | map((fruit, boxes) -> (fruit, (((boxes, 5) sub, 0) max, 2) div));

output "stock" = stock;
```

```extra
(0, 0) deliveries + (1, 9)
(1, 1) deliveries + (1, 30)
```
