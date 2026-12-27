# Values with several forms

An `enum` is a value that takes one of several forms, each with its own contents.
A `struct` gives names to the fields of a value.
DDIR has no NULL: when something can be missing, you say so with a form of its own.

`match` takes a value apart, with one step for each form.
You must cover them all.

```program
type Text = List(int);
enum Status = Placed | Shipped int | Returned Text;   -- the day, the reason
struct Order = { store: int, dollars: int, status: Status };

let orders = input "orders" : (int, Order);

let shipped = orders | filter((id, order : Order) ->
    order.status match (Placed (_ -> 0), Shipped (_ -> 1), Returned (_ -> 0)));

output "shipped" = shipped | map((id, order : Order) -> (id, order.dollars));
```

```rows
orders (7, (1, 40, Shipped(1)))
orders (8, (2, 15, Placed))
orders (9, (1, 60, Returned("too small")))
```

```settings
check: on_the_way
```

## Task

Add an output `"on_the_way"` with rows `(id, day)`: the day each shipped order was sent, and -1 for an order still `Placed`.
Leave out returned orders.

## Hint

Filter out the returned orders first, then map the rest to a day.
The second `match` must still cover `Returned`, though no such row reaches it.

```solution
type Text = List(int);
enum Status = Placed | Shipped int | Returned Text;
struct Order = { store: int, dollars: int, status: Status };

let orders = input "orders" : (int, Order);

let shipped = orders | filter((id, order : Order) ->
    order.status match (Placed (_ -> 0), Shipped (_ -> 1), Returned (_ -> 0)));

output "shipped" = shipped | map((id, order : Order) -> (id, order.dollars));

output "on_the_way" = orders
    | filter((id, order : Order) ->
        order.status match (Placed (_ -> 1), Shipped (_ -> 1), Returned (_ -> 0)))
    | map((id, order : Order) ->
        (id, order.status match (Placed (_ -> -1), Shipped (day -> day), Returned (_ -> 0))));
```

```extra
orders (1, (1, 1, Placed))
orders (2, (1, 1, Returned("x")))
orders (3, (1, 1, Shipped(9)))
```
