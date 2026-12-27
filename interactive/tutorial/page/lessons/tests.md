# Ask whether there is a match

Who has ordered something?
A match is not quite the way to ask.
It gives a row for each pair that matches, so in `"matches"` Ada is there twice, once for each order.

`?orders(who, _)` only asks whether there is an order, however many there are.
In `"buyers"` Ada is there once.

`!orders(who, _)` asks the opposite, and keeps a row if there is no order.
Between them, `?` and `!` put every customer on exactly one side.

An underscore means any value.
A test cannot name anything new, because it only says yes or no.

```program
type Text = List(int);
let people = input "people" : (Text, Text);   -- the customer, and their city
let orders = input "orders" : (Text, int);    -- the customer, and the dollars

output "matches" = people(who, city) * orders(who, _)  |- (who, city);
output "buyers"  = people(who, city) * ?orders(who, _) |- (who, city);
```

```rows
people ("Ada", "Oslo")
people ("Bo", "Lima")
people ("Cy", "Lima")
orders ("Ada", 40)
orders ("Ada", 95)
orders ("Bo", 15)
```

```settings
check: quiet
```

## Task

Add an output `"quiet"` with the customers who have not ordered, as rows `(who, city)`.

## Hint

It is the rule for `"buyers"`, with one character changed.

```solution
type Text = List(int);
let people = input "people" : (Text, Text);   -- the customer, and their city
let orders = input "orders" : (Text, int);    -- the customer, and the dollars

output "matches" = people(who, city) * orders(who, _)  |- (who, city);
output "buyers"  = people(who, city) * ?orders(who, _) |- (who, city);
output "quiet"   = people(who, city) * !orders(who, _) |- (who, city);
```

```extra
people ("a", "x")
people ("b", "y")
people ("c", "y")
orders ("b", 3)
orders ("b", 4)
```
