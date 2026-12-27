# Name a piece and use it again

A `func` is a piece of program with its own inputs and outputs.
The names in angle brackets stand for any shape, so one function works for many kinds of rows.
`call` runs it, and `::` reads one of its outputs.

DDIR checks a function even if nothing calls it.
Functions are also an experiment for now.

```program
type Text = List(int);

-- The rows on the left whose key is not on the right.
func unmatched<K, A, B> {
    input left  : (K, A);
    input right : (K, B);
    let present = right | map((k, _) -> (k, ())) | distinct;
    output rows = left - (left | join(present, (k, (a, ())) -> (k, a)));
}

let orders = input "orders" : (int, int);    -- customer -> dollars
let names  = input "names"  : (int, Text);   -- customer -> name

let nameless = call unmatched { left = orders, right = names };
output "orders_without_name" = nameless::rows;
```

```rows
orders (1, 40)
orders (2, 15)
names  (1, "Ada")
names  (3, "Cy")
```

```settings
check: names_without_order
```

## Task

Call the same function again to make an output `"names_without_order"`.

## Hint

Swap the two arguments, and give the result a new name.

```solution
type Text = List(int);

func unmatched<K, A, B> {
    input left  : (K, A);
    input right : (K, B);
    let present = right | map((k, _) -> (k, ())) | distinct;
    output rows = left - (left | join(present, (k, (a, ())) -> (k, a)));
}

let orders = input "orders" : (int, int);
let names  = input "names"  : (int, Text);

let nameless = call unmatched { left = orders, right = names };
output "orders_without_name" = nameless::rows;

let idle = call unmatched { left = names, right = orders };
output "names_without_order" = idle::rows;
```

```extra
names (1, "a")
names (2, "b")
orders (1, 1)
```
