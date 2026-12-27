# Write matches as rules

Longer matches are easier to read as a rule.
Name the parts of each row, and use the same name twice where values must agree.
After `|-` comes the row to make.

A line that starts with `@` works on values you have already named.
`@gt(x, 20)` keeps a row if `x` is greater than 20.
`@add(x, y, z)` adds `x` and `y`, and calls the result `z`.

DDIR turns a rule into the same maps and joins you would write by hand.
This notation is still an experiment, and may change.

```program
type Text = List(int);
let orders   = input "orders"   : (Text, int);    -- the customer, and the dollars
let people   = input "people"   : (Text, Text);   -- the customer, and their city
let shipping = input "shipping" : (Text, int);    -- the city, and the cost to ship there

-- Large orders, by city.
output "large" = orders(who, dollars)
               * people(who, city)
               * @gt(dollars, 20)
               |- (city, (who, dollars));
```

```rows
people   ("Ada", "Oslo")
people   ("Bo", "Lima")
people   ("Cy", "Lima")
orders   ("Ada", 40)
orders   ("Bo", 15)
orders   ("Bo", 60)
shipping ("Oslo", 5)
shipping ("Lima", 9)
```

```settings
check: to_pay
```

## Task

Add an output `"to_pay"` with a row `(who, total)` for each order: its dollars, and the cost to ship to that customer's city.

## Hint

Match `orders`, then `people` to learn the `city`, then `shipping` to learn its `cost`.
`@add` gives you the `total`.

```solution
type Text = List(int);
let orders   = input "orders"   : (Text, int);    -- the customer, and the dollars
let people   = input "people"   : (Text, Text);   -- the customer, and their city
let shipping = input "shipping" : (Text, int);    -- the city, and the cost to ship there

-- Large orders, by city.
output "large" = orders(who, dollars)
               * people(who, city)
               * @gt(dollars, 20)
               |- (city, (who, dollars));

output "to_pay" = orders(who, dollars)
                * people(who, city)
                * shipping(city, cost)
                * @add(dollars, cost, total)
                |- (who, total);
```

```extra
people ("a", "x")
people ("b", "y")
orders ("a", 3)
orders ("a", 4)
orders ("b", 5)
shipping ("x", 1)
```
