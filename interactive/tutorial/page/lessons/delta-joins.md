# Join without storing the middle

A chain of joins stores every partial match, and that can be far more than the inputs hold.
A delta join stores only the inputs.
Each change to one input looks up the others as they were at that time.

`half_join` does the lookup.
It takes a lifted stream, and it does not react when the other side changes.
So you write one path for each input.
When both sides change at the same time, exactly one path must count the pair: one path looks up rows at *or before* its time (`0`), and the other only rows *strictly before* it (`1`).

This program has a bug.
`"mistakes"` compares it with an ordinary join, and should always be empty.

```program
let orders = input "orders" : (int, int);   -- customer -> dollars
let people = input "people" : (int, int);   -- customer -> city

let from_orders = orders | lift
    | half_join(people, 0, (c, ((dollars, city), t)) -> (c, ((dollars, city), t)));
let from_people = people | lift
    | half_join(orders, 0, (c, ((city, dollars), t)) -> (c, ((dollars, city), t)));

-- Each match belongs at the later of the two times, which is t.
let delta = from_orders + from_people
    | delay((_, (_, t)) -> t)
    | map((c, (match_, _)) -> (c, match_));

output "matches"  = delta;
output "mistakes" = delta - (orders | join(people));
```

```log
0 orders + (1, 40)
0 people + (1, 900)
1 orders + (1, 95)
2 people + (2, 901)
3 orders + (2, 15)
4 orders + (3, 60)
4 people + (3, 902)
```

```settings
last: 5
show: 0
```

## Task

Fix the program so that `"mistakes"` is always empty.

## Hint

At time 0 both rows are new, and each path finds the other.
Make one of the two paths strict.

```solution
let orders = input "orders" : (int, int);   -- customer -> dollars
let people = input "people" : (int, int);   -- customer -> city

let from_orders = orders | lift
    | half_join(people, 0, (c, ((dollars, city), t)) -> (c, ((dollars, city), t)));
let from_people = people | lift
    | half_join(orders, 1, (c, ((city, dollars), t)) -> (c, ((dollars, city), t)));

-- Each match belongs at the later of the two times, which is t.
let delta = from_orders + from_people
    | delay((_, (_, t)) -> t)
    | map((c, (match_, _)) -> (c, match_));

output "matches"  = delta;
output "mistakes" = delta - (orders | join(people));
```

```extra
0 orders + (1, 1)
0 people + (1, 2)
1 orders - (1, 1)
1 people - (1, 2)
2 people + (1, 3)
2 orders + (1, 4)
```
