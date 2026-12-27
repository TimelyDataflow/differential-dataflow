# Match rows by key

`a | join(b)` pairs every row of `a` with every row of `b` that has the same key.
The step you give it receives the key and the two values.
Exactly equal keys match, so you often `map` first to put the right thing in the key.

Both of Ada's orders match her one city.
Cy has no orders, so nothing comes out for Cy.
Counts multiply: a row that is there twice on one side and three times on the other matches six times.

```program
type Text = List(int);
let orders = input "orders" : (Text, int);    -- customer -> dollars
let people = input "people" : (Text, Text);   -- customer -> city

output "sales" = orders
    | join(people, (customer, (dollars, city)) -> (city, dollars));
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
check: by_city
```

## Task

Add an output `"by_city"` with the total dollars for each city.

## Hint

The rows of `sales` are already keyed by city.
Name them with `let`, and use the name twice.

```solution
type Text = List(int);
let orders = input "orders" : (Text, int);
let people = input "people" : (Text, Text);

let sales = orders
    | join(people, (customer, (dollars, city)) -> (city, dollars));

output "sales" = sales;
output "by_city" = sales | scale | count;
```

```extra
people ("a", "x")
people ("b", "x")
orders ("a", 3)
orders ("b", 4)
orders ("c", 5)
```
