# Collections of rows

A DDIR program reads collections of rows and describes new ones.
An `input` declares the shape of its rows, and an `output` is an answer.
In these lessons the rows of every input are pairs: a key and a value.
The rows of an output must be pairs too.
In between, a row can be anything.

Below the program is the data, one row to a line, after the name of its input.

You can type in both boxes.
Try it now: add the line `web (3, 10)` to the input rows, and watch the output.
You cannot break anything, and "Start this lesson over" brings back the original.

A collection counts its rows.
The web store sold `(1, 40)` twice, so that row has a count of 2.
You can also write it once, as `web 2 * (1, 40)`.

```program
-- Rows are (store, dollars).
let web  = input "web"  : (int, int);
let shop = input "shop" : (int, int);

output "all" = web;
```

```rows
web  (1, 40)
web  (1, 40)
web  (2, 15)
shop (3, 25)
shop (2, 15)
```

## Task

Make `all` hold the rows of both inputs.
`a + b` puts two collections together, and adds the counts of rows that are in both.
`a - b` subtracts them, and a count can go below zero.

## Hint

Change the last line to `output "all" = web + shop;`

```solution
let web  = input "web"  : (int, int);
let shop = input "shop" : (int, int);

output "all" = web + shop;
```

```extra
web (1, 1)
shop 2 * (1, 1)
shop (4, 1)
```
