# What this is for

You could write parts of this in SQL.
There, you ask a question and get an answer, and when the data changes you ask again.
Here, you write the question once and the answer stays right as the data changes, even when the question has a loop in it.

The program below asks which cities you can reach from Oslo, with any number of flights.
You do not need to read it yet.
Click the times under it.
At time 2 the route from Oslo to Paris closes.
Paris, Lima and Quito still have flights to each other, in a circle, but you can no longer get to any of them.
DDIR takes them all out, and nothing in the program says how.

We start with data that holds still, because that is all you need to write programs like this one.
Then we let it move.

```program
type Text = List(int);
let routes = input "routes" : (Text, Text);   -- from -> to
let home   = input "home"   : (Text, ());

let search = loop {
    var seen : (Text, ());
    let next = seen | join(routes, (from, ((), to)) -> (to, ()));
    set seen = home + next | distinct;
};

output "reached" = search::seen;
```

```log
0 home   + ("Oslo", ())
0 routes + ("Oslo", "Paris")
0 routes + ("Paris", "Lima")
0 routes + ("Lima", "Quito")
0 routes + ("Quito", "Paris")
1 routes + ("Quito", "Cusco")
2 routes - ("Oslo", "Paris")
3 routes + ("Oslo", "Cusco")
```

```settings
last: 4
show: 2
```
