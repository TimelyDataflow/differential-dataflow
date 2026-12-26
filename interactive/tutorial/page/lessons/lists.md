# Text, lists, and many rows from one

Values can hold lists, and text is a list of characters.
`type` gives a shape a shorter name.

`flatmap` turns one row into a list of rows.
Here a note becomes one row per word.
A step inside a list can only see the list's own items, so `cap_list` first pairs every item with something it needs, here the note's id.

```program
type Text = List(int);
let notes = input "notes" : (int, Text);

output "words" = notes
    | flatmap((id, text) ->
        (id, text split " ") cap_list map ((id, word) -> (word, id)));
```

```rows
notes (1, "call the bank")
notes (2, "the plumber is late")
```

```settings
check: lengths
```

## Task

Add an output `"lengths"` with a row `(word, length)` for each word in each note.
`len` gives the length of a list.

## Hint

You do not need the id, so there is nothing to pair up: `text split " " map (word -> (word, word len))`.

```solution
type Text = List(int);
let notes = input "notes" : (int, Text);

output "words" = notes
    | flatmap((id, text) ->
        (id, text split " ") cap_list map ((id, word) -> (word, id)));

output "lengths" = notes
    | flatmap((id, text) -> text split " " map (word -> (word, word len)));
```

```extra
notes (1, "a bb a")
notes (2, "ccc")
```
