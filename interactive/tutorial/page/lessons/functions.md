# Name a piece and use it again

A `func` is a piece of program with inputs and outputs of its own.
`call` runs it on collections you choose, and `::` reads one of its outputs.

The name in angle brackets stands for any shape.
Here `R` is `(Text, int)`, because that is the shape of the books.
The next call can use another shape.

DDIR checks a function even if nothing calls it.
Functions are an experiment for now, and may change.

```program
type Text = List(int);

-- What is left after some rows are taken away.
func left_over<R> {
    input had  : R;
    input gone : R;
    output rows = had - gone;
}

let books = input "books" : (Text, int);   -- the title, and its shelf
let lent  = input "lent"  : (Text, int);
let seats = input "seats" : (int, ());     -- the seat number
let taken = input "taken" : (int, ());

let shelved = call left_over { had = books, gone = lent };
output "on_the_shelf" = shelved::rows;
```

```rows
books 2 * ("Emma", 1)
books ("Dune", 4)
lent  ("Emma", 1)
lent  ("Dune", 4)
seats (1, ())
seats (2, ())
seats (3, ())
taken (2, ())
```

```settings
check: free
```

## Task

Call the same function for the seats, to make an output `"free"`.

## Hint

It is the same two lines again, with another name for the result.

```solution
type Text = List(int);

func left_over<R> {
    input had  : R;
    input gone : R;
    output rows = had - gone;
}

let books = input "books" : (Text, int);
let lent  = input "lent"  : (Text, int);
let seats = input "seats" : (int, ());
let taken = input "taken" : (int, ());

let shelved = call left_over { had = books, gone = lent };
output "on_the_shelf" = shelved::rows;

let empty = call left_over { had = seats, gone = taken };
output "free" = empty::rows;
```

```extra
seats (7, ())
seats (8, ())
taken (8, ())
```
