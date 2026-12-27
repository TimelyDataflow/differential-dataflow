# Write matches as rules

Longer matches are easier to read as a rule.
Name the parts of each row, and use the same name twice where values must agree.
After `|-` comes the row to make.

`?b(…)` keeps a row only if `b` has a match, and `!b(…)` keeps it only if `b` has none.
`@gt(x, 20)` compares two values, and `@add(x, y, z)` computes `z`.
An underscore means any value.

DDIR turns a rule into the same maps and joins you would write by hand.
This notation is still an experiment, and may change.

```program
type Text = List(int);
let orders  = input "orders"  : (Text, int);    -- customer -> dollars
let people  = input "people"  : (Text, Text);   -- customer -> city
let blocked = input "blocked" : (Text, ());     -- customer

-- Large orders from customers who are not blocked, by city.
output "good" = orders(who, dollars) * people(who, city) * !blocked(who, _) * @gt(dollars, 20)
             |- (city, (who, dollars));
```

```rows
people  ("Ada", "Oslo")
people  ("Bo", "Lima")
people  ("Cy", "Lima")
orders  ("Ada", 40)
orders  ("Bo", 15)
orders  ("Bo", 60)
blocked ("Ada", ())
```

```settings
check: quiet
```

## Task

Add an output `"quiet"` with rows `(who, city)` for the people who have placed no orders.

## Hint

Start from `people(who, city)` and add one test with `!`.

```solution
type Text = List(int);
let orders  = input "orders"  : (Text, int);
let people  = input "people"  : (Text, Text);
let blocked = input "blocked" : (Text, ());

output "good" = orders(who, dollars) * people(who, city) * !blocked(who, _) * @gt(dollars, 20)
             |- (city, (who, dollars));

output "quiet" = people(who, city) * !orders(who, _) |- (who, city);
```

```extra
people ("a", "x")
people ("b", "y")
orders ("a", 3)
orders ("a", 4)
```
