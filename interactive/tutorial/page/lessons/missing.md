# Fill in what is missing

A match drops rows that match nothing, so an order from a customer with no name would disappear.
To keep it, write two rules: one for the orders with a name, and one, with `!`, for the orders without.
Then add the two together.

An `enum` says which is which, and `x inject Known` builds one of its forms.

```program
type Text = List(int);
enum Name = Known Text | Unknown;

let orders = input "orders" : (int, int);    -- customer -> dollars
let names  = input "names"  : (int, Text);   -- customer -> name

let matched   = orders(c, dollars) * names(c, name) |- (c, (dollars, name inject Known));
let unmatched = orders(c, dollars) * !names(c, _)   |- (c, (dollars, () inject Unknown));

output "orders" = matched + unmatched;
```

```rows
orders (1, 40)
orders (2, 15)
orders (2, 70)
names  (1, "Ada")
```

```settings
check: labels
```

## Task

Add an output `"labels"` with rows `(customer, name)`, one per customer with an order.
Use the text `"guest"` when there is no name.

## Hint

Get one row per customer first, with `map` and `distinct`.
Then add up two rules, one with `names` and one with `!names`.

```solution
type Text = List(int);
enum Name = Known Text | Unknown;

let orders = input "orders" : (int, int);
let names  = input "names"  : (int, Text);

let matched   = orders(c, dollars) * names(c, name) |- (c, (dollars, name inject Known));
let unmatched = orders(c, dollars) * !names(c, _)   |- (c, (dollars, () inject Unknown));

output "orders" = matched + unmatched;

let buyers  = orders | map((c, _) -> (c, ())) | distinct;
let named   = buyers(c, _) * names(c, name) |- (c, name);
let unnamed = buyers(c, _) * !names(c, _)   |- (c, "guest");
output "labels" = named + unnamed;
```

```extra
orders (5, 1)
orders (5, 2)
orders (6, 3)
names (5, "Z")
```
