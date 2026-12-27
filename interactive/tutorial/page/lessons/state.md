# Build a table from commands

Inputs only add and remove rows.
Often you get commands: set key 1 to this value, whatever it was before.
A variable outside a loop can hold the table those commands build.

In each step, take the table from the last step, drop the keys being written, and add the new rows.
The result is both the answer now and the table for the next step.
The log never removes anything.

```program
let puts = input "puts" : (int, int);   -- set this key to this value

-- A command counts only in the step when it arrives.
var old_puts : (int, int);
set old_puts = puts;
let writes  = puts - old_puts | min;    -- two writes at once: the smaller wins
let touched = writes | map((k, _) -> (k, ()));

var table : (int, int);
let kept = table(k, v) * !touched(k, _) |- (k, v);
let now  = kept + writes;
set table = now;

output "table" = now;
```

```log
0 puts + (1, 10)
0 puts + (2, 20)
1 puts + (1, 11)
3 puts + (1, 12)
3 puts + (3, 30)
```

```settings
last: 5
show: 1
```

## Task

Add an input `"dels" : (int, ())`.
A delete removes the key's row from the table.
If a put and a delete for one key arrive in the same step, the put wins.

```task-log
0 puts + (1, 10)
0 puts + (2, 20)
1 puts + (1, 11)
2 dels + (2, ())
3 puts + (1, 12)
3 dels + (1, ())
4 puts + (2, 21)
```

## Hint

Find this step's deletes the way `writes` does, with a second variable.
A deleted key is a touched key, with nothing written back.
Use `distinct` on `touched`, since a key can now be there twice.

```solution
let puts = input "puts" : (int, int);
let dels = input "dels" : (int, ());

var old_puts : (int, int);
set old_puts = puts;
let writes = puts - old_puts | min;

var old_dels : (int, ());
set old_dels = dels;
let touched = (writes | map((k, _) -> (k, ()))) + (dels - old_dels) | distinct;

var table : (int, int);
let kept = table(k, v) * !touched(k, _) |- (k, v);
let now  = kept + writes;
set table = now;

output "table" = now;
```

```extra
0 puts + (1, 1)
1 dels + (1, ())
1 dels + (2, ())
2 puts + (2, 5)
3 puts + (2, 6)
4 dels + (2, ())
```
