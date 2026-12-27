# Build a table from commands

You have a table, and commands arrive: set key 1 to 11, whatever it was before.
How would you update the table?

Take the table as it was.
Keep the rows nobody wrote to.
Put in the new ones.
That is the table for next time.

The program says just that, for one step.
There is no loop to write: DDIR applies it at every time in the log, and `var` carries the table from each step to the next.

The log adds each command, and takes it back once it has done its work.
The table keeps the value, so it does not matter when: change `2 puts - (1, 11)` to time 3, and the table is the same.
Only take back the old value by the time a new one comes, or the smaller of the two wins.

It reads like a list of things to do, but each line is a rule that holds at every time.
Try it: move `set table = now;` up to the top, and see that nothing changes.

```program
let puts = input "puts" : (int, int);   -- set this key to this value

-- The table, as the last step left it.
var table : (int, int);

-- Keep the rows nobody wrote to, and put in the new ones.
let writes = puts | min;    -- two writes to one key: the smaller wins
let kept   = table(k, v) * !writes(k, _) |- (k, v);
let now    = kept + writes;

-- That is the table the next step starts from.
set table = now;

output "table" = now;
```

```log
0 puts + (1, 10)
0 puts + (2, 20)
1 puts - (1, 10)
1 puts - (2, 20)
1 puts + (1, 11)
2 puts - (1, 11)
3 puts + (1, 12)
3 puts + (3, 30)
4 puts - (1, 12)
4 puts - (3, 30)
```

```settings
last: 5
show: 0
```

## Task

Add an input `"dels" : (int, ())`.
A delete removes the key's row from the table.
If a put and a delete for one key arrive in the same step, the put wins.

```task-log
0 puts + (1, 10)
0 puts + (2, 20)
1 puts - (1, 10)
1 puts - (2, 20)
1 puts + (1, 11)
2 puts - (1, 11)
2 dels + (2, ())
3 dels - (2, ())
3 puts + (1, 12)
3 dels + (1, ())
4 puts - (1, 12)
4 dels - (1, ())
4 puts + (2, 21)
5 puts - (2, 21)
```

## Hint

A row is kept if nobody wrote to its key, and nobody deleted it.
So `kept` needs one more test.

```solution
let puts = input "puts" : (int, int);
let dels = input "dels" : (int, ());

var table : (int, int);

let writes = puts | min;
let kept   = table(k, v) * !writes(k, _) * !dels(k, _) |- (k, v);
let now    = kept + writes;
set table = now;

output "table" = now;
```

```extra
0 puts + (1, 1)
1 puts - (1, 1)
1 dels + (1, ())
1 dels + (2, ())
2 dels - (1, ())
2 dels - (2, ())
2 puts + (2, 5)
3 puts - (2, 5)
3 puts + (2, 6)
4 puts - (2, 6)
4 dels + (2, ())
5 dels - (2, ())
```
