# Now the data changes

Pause here.
Every program so far described its answers for data that held still.
Now the data moves, and the programs do not change at all.
This is the finished program from "Match rows by key".

In place of plain rows there is now a log.
Each line has a time, an input, and a row to add (`+`) or remove (`-`).
The output has a log of its own, in the same form.
Click a time to see the input and the output then, and the lines of that time in both logs.
The output is always what the program gives for the input at that time.

At time 2 Ada moves: one row leaves and another arrives.
Both of her orders move with her, and two totals change.
What DDIR passes from step to step is the changes themselves, which are rows with counts such as 1 and -1.

```program
type Text = List(int);
let orders = input "orders" : (Text, int);
let people = input "people" : (Text, Text);

let sales = orders
    | join(people, (customer, (dollars, city)) -> (city, dollars));

output "sales" = sales;
output "by_city" = sales | scale | count;
```

```log
0 people + ("Ada", "Oslo")
0 people + ("Bo", "Lima")
0 orders + ("Ada", 40)
0 orders + ("Bo", 15)
1 orders + ("Ada", 95)
2 people - ("Ada", "Oslo")
2 people + ("Ada", "Lima")
```

```settings
last: 4
```

## Task

This time, change the log.
Bo's order of 15 is cancelled at time 3.

## Hint

A cancelled order is a row that leaves: `3 orders - (…)`, with the row just as it came in.

```solution-log
0 people + ("Ada", "Oslo")
0 people + ("Bo", "Lima")
0 orders + ("Ada", 40)
0 orders + ("Bo", 15)
1 orders + ("Ada", 95)
2 people - ("Ada", "Oslo")
2 people + ("Ada", "Lima")
3 orders - ("Bo", 15)
```
