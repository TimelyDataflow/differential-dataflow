# Start from what you want

Since the order of statements does not matter, you can write a program in the order you would explain it.
Say what you want first, using names you have not explained yet.
Then give each name a line of its own.

Here a shop asks what to order.
That is what is `wanted`, less what is `on_hand`.
Neither one is an input: they are ideas, and the lines below say what each of them means.
The inputs come last, once you know what they are for.

Now read the program from the bottom up.
It starts with five inputs, and you have to guess where they are going.

Both ways give the same answer.
Most lessons here put the inputs first, so that you see the data.
Starting from the top helps when you do not know yet which pieces you will need.

```program
type Text = List(int);

-- What should we order?
output "to_order" = wanted - on_hand;

-- What customers asked for, and what we want to show in the window.
let wanted = asked + window;

-- What is in the shop or on its way, and not broken.
let on_hand = shelf + coming - broken;

let asked  = input "asked"  : (Text, ());
let window = input "window" : (Text, ());
let shelf  = input "shelf"  : (Text, ());
let coming = input "coming" : (Text, ());
let broken = input "broken" : (Text, ());
```

```rows
asked  3 * ("lamp", ())
asked  ("chair", ())
window ("lamp", ())
window ("kite", ())
shelf  2 * ("lamp", ())
broken ("lamp", ())
coming ("chair", ())
```

```settings
check: to_order
```

## Task

Some broken things get repaired, and then we have them again.
Add an input `"repaired"`, and take it into account.
Then repair the lamp, and see that we order one less.

## Hint

Only one idea changes: what it means to be `on_hand`.
The new row is `repaired ("lamp", ())`.

```solution
type Text = List(int);

-- What should we order?
output "to_order" = wanted - on_hand;

-- What customers asked for, and what we want to show in the window.
let wanted = asked + window;

-- What is in the shop or on its way, and not broken.
let on_hand = shelf + coming - broken + repaired;

let asked  = input "asked"  : (Text, ());
let window = input "window" : (Text, ());
let shelf  = input "shelf"  : (Text, ());
let coming = input "coming" : (Text, ());
let broken = input "broken" : (Text, ());
let repaired = input "repaired" : (Text, ());
```

```solution-log
asked  3 * ("lamp", ())
asked  ("chair", ())
window ("lamp", ())
window ("kite", ())
shelf  2 * ("lamp", ())
broken ("lamp", ())
coming ("chair", ())
repaired ("lamp", ())
```

```extra
asked 4 * ("a", ())
window ("b", ())
shelf 2 * ("a", ())
broken 2 * ("a", ())
repaired ("a", ())
```
