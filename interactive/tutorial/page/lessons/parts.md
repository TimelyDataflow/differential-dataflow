# The parts of a program

A program is a list of statements, and each one ends with `;`.

`type` gives a shape a shorter name.
`input` is data that comes from outside.
`let` names a collection, so that you can use it later, as often as you like.
`output` is what you get to see: a `let` alone shows nothing.

The order of the statements does not matter.
Try it: move the `output` line to the top, and see that the answer stays the same.
Anything after `--` is a comment.

```program
type Text = List(int);                       -- text is a list of characters

let bought   = input "bought"   : (Text, int);   -- the thing, and its price
let gifts    = input "gifts"    : (Text, int);
let returned = input "returned" : (Text, int);

let owned = bought + gifts;

output "have" = owned - returned;
```

```rows
bought   ("lamp", 30)
bought   ("chair", 45)
gifts    ("kite", 12)
returned ("chair", 45)
```

```settings
check: have
```

## Task

Some things get lost, too.
Read them from a new input, `"lost"`, and take them out of `"have"`.
Then lose the kite.

## Hint

Copy the line for `returned` and change both names in it.
The new row is `lost ("kite", 12)`, under the program.

```solution
type Text = List(int);

let bought   = input "bought"   : (Text, int);
let gifts    = input "gifts"    : (Text, int);
let returned = input "returned" : (Text, int);
let lost     = input "lost"     : (Text, int);

let owned = bought + gifts;

output "have" = owned - returned - lost;
```

```solution-log
bought   ("lamp", 30)
bought   ("chair", 45)
gifts    ("kite", 12)
returned ("chair", 45)
lost     ("kite", 12)
```

```extra
bought 2 * ("a", 1)
gifts ("b", 2)
lost ("a", 1)
```
