# Text, lists, and many rows from one

Values can hold lists, and text is a list of characters.
`type` gives a shape a shorter name.

`flatmap` turns one row into a list of rows.
Here a note becomes one row per word, and `map` then puts the word first.
A word alone does not say which note it came from, so `cap_list` pairs every word with the note's id.

```program
type Text = List(int);
let notes = input "notes" : (int, Text);

output "words" = notes
    | flatmap((id, text) -> (id, text split " ") cap_list)
    | map((id, word) -> (word, id));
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

You do not need the id, so there is nothing to pair up: `flatmap((id, text) -> text split " ")` gives rows that are just words.

```solution
type Text = List(int);
let notes = input "notes" : (int, Text);

output "words" = notes
    | flatmap((id, text) -> (id, text split " ") cap_list)
    | map((id, word) -> (word, id));

output "lengths" = notes
    | flatmap((id, text) -> text split " ")
    | map(word -> (word, word len));
```

```extra
notes (1, "a bb a")
notes (2, "ccc")
```
