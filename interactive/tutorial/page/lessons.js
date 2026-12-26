// The lessons, in order. Each has a program and input rows to run it on, and most have a task:
// `solution` is one program that does it, and `extra` is a second set of rows used only for
// checking. A lesson marked `still` has plain rows and no times. In the others the rows are a log.
// A task with `solutionLog` asks for a change to the log and not to the program.
const LESSONS = [
{ id: 'start', at: [2], part: 'Start here', title: 'What this is for',
  text: `<p>You could write parts of this in SQL. There, you ask a question and get an answer, and when the data changes you ask again. Here, you write the question once and the answer stays right as the data changes, even when the question has a loop in it.</p>
<p>The program below asks which cities you can reach from Oslo, with any number of flights. You do not need to read it yet. Click the times under it. At time 2 the route from Oslo to Paris closes. Paris, Lima and Quito still have flights to each other, in a circle, but you can no longer get to any of them. DDIR takes them all out, and nothing in the program says how.</p>
<p>We start with data that holds still, because that is all you need to write programs like this one. Then we let it move.</p>`,
  program: `type Text = List(int);
let routes = input "routes" : (Text, Text);   -- from -> to
let home   = input "home"   : (Text, ());

let search = loop {
    var seen : (Text, ());
    let next = seen | join(routes, (from, ((), to)) -> (to, ()));
    set seen = home + next | distinct;
};

output "reached" = search::seen;`,
  log: `0 home   + ("Oslo", ())
0 routes + ("Oslo", "Paris")
0 routes + ("Paris", "Lima")
0 routes + ("Lima", "Quito")
0 routes + ("Quito", "Paris")
1 routes + ("Quito", "Cusco")
2 routes - ("Oslo", "Paris")
3 routes + ("Oslo", "Cusco")`, horizon: [4] },

{ id: 'rows', part: 'Rows', title: 'Collections of rows',
  text: `<p>A DDIR program reads collections of rows and describes new ones. An <code>input</code> declares the shape of its rows, and an <code>output</code> is an answer. In these lessons the rows of every input are pairs: a key and a value. The rows of an output must be pairs too. In between, a row can be anything.</p>
<p>Below the program is the data, one row to a line, after the name of its input. Change the program or the data, and the answers follow.</p>
<p>A collection counts its rows. The web store sold <code>(1, 40)</code> twice, so that row has a count of 2. You can also write it once, as <code>web 2 * (1, 40)</code>.</p>`,
  program: `-- Rows are (store, dollars).
let web  = input "web"  : (int, int);
let shop = input "shop" : (int, int);

output "all" = web;`,
  log: `web  (1, 40)
web  (1, 40)
web  (2, 15)
shop (3, 25)
shop (2, 15)`, still: true,
  task: `Make <code>all</code> hold the rows of both inputs. <code>a + b</code> puts two collections together, and adds the counts of rows that are in both. <code>a - b</code> subtracts them, and a count can go below zero.`,
  hint: `Change the last line to <code>output "all" = web + shop;</code>`,
  solution: `let web  = input "web"  : (int, int);
let shop = input "shop" : (int, int);

output "all" = web + shop;`,
  extra: `web (1, 1)
shop 2 * (1, 1)
shop (4, 1)` },

{ id: 'map-filter', part: 'Rows', title: 'Change rows and choose rows',
  text: `<p><code>map</code> turns each row into another. <code>filter</code> keeps the rows that pass a test. The <code>|</code> sends a collection into the next step, and <code>(pattern -> result)</code> says what to do with one row.</p>
<p>Inside a step, operations come <em>after</em> their arguments: <code>(a, b) add</code>, not <code>a + b</code>. Comparisons are <code>eq ne lt le gt ge</code>, and arithmetic is <code>add sub mul div rem</code>. A <code>filter</code> keeps a row when its result is not zero.</p>
<p>These steps look at one row at a time, and know nothing about the others.</p>`,
  program: `-- Rows are order -> (store, dollars).
let orders = input "orders" : (int, (int, int));

let large = orders | filter((order, (store, dollars)) -> (dollars, 30) ge);

output "by_store" = large | map((order, (store, dollars)) -> (store, dollars));`,
  log: `orders (100, (1, 40))
orders (101, (2, 15))
orders (102, (1, 95))
orders (103, (2, 30))`, still: true,
  task: `Add an output <code>"cents"</code> with rows <code>(order, cents)</code>, for the orders of store 1 only. A dollar is 100 cents.`,
  hint: `Filter with <code>(store, 1) eq</code>, then map to <code>(order, (dollars, 100) mul)</code>.`,
  solution: `let orders = input "orders" : (int, (int, int));

let large = orders | filter((order, (store, dollars)) -> (dollars, 30) ge);

output "by_store" = large | map((order, (store, dollars)) -> (store, dollars));

output "cents" = orders
    | filter((order, (store, dollars)) -> (store, 1) eq)
    | map((order, (store, dollars)) -> (order, (dollars, 100) mul));`, check: ['cents'],
  extra: `orders (1, (1, 3))
orders (2, (3, 3))
orders (3, (1, 50))` },

{ id: 'lists', part: 'Rows', title: 'Text, lists, and many rows from one',
  text: `<p>Values can hold lists, and text is a list of characters. <code>type</code> gives a shape a shorter name.</p>
<p><code>flatmap</code> turns one row into a list of rows. Here a note becomes one row per word. A step inside a list can only see the list’s own items, so <code>cap_list</code> first pairs every item with something it needs, here the note’s id.</p>`,
  program: `type Text = List(int);
let notes = input "notes" : (int, Text);

output "words" = notes
    | flatmap((id, text) ->
        (id, text split " ") cap_list map ((id, word) -> (word, id)));`,
  log: `notes (1, "call the bank")
notes (2, "the plumber is late")`, still: true,
  task: `Add an output <code>"lengths"</code> with a row <code>(word, length)</code> for each word in each note. <code>len</code> gives the length of a list.`,
  hint: `You do not need the id, so there is nothing to pair up: <code>text split " " map (word -> (word, word len))</code>.`,
  solution: `type Text = List(int);
let notes = input "notes" : (int, Text);

output "words" = notes
    | flatmap((id, text) ->
        (id, text split " ") cap_list map ((id, word) -> (word, id)));

output "lengths" = notes
    | flatmap((id, text) -> text split " " map (word -> (word, word len)));`, check: ['lengths'],
  extra: `notes (1, "a bb a")
notes (2, "ccc")` },

{ id: 'variants', part: 'Rows', title: 'Values with several forms',
  text: `<p>An <code>enum</code> is a value that takes one of several forms, each with its own contents. A <code>struct</code> gives names to the fields of a value. DDIR has no NULL: when something can be missing, you say so with a form of its own.</p>
<p><code>match</code> takes a value apart, with one step for each form. You must cover them all.</p>`,
  program: `type Text = List(int);
enum Status = Placed | Shipped int | Returned Text;   -- the day, the reason
struct Order = { store: int, dollars: int, status: Status };

let orders = input "orders" : (int, Order);

let shipped = orders | filter((id, order : Order) ->
    order.status match (Placed (_ -> 0), Shipped (_ -> 1), Returned (_ -> 0)));

output "shipped" = shipped | map((id, order : Order) -> (id, order.dollars));`,
  log: `orders (7, (1, 40, Shipped(1)))
orders (8, (2, 15, Placed))
orders (9, (1, 60, Returned("too small")))`, still: true,
  task: `Add an output <code>"on_the_way"</code> with rows <code>(id, day)</code>: the day each shipped order was sent, and -1 for an order still <code>Placed</code>. Leave out returned orders.`,
  hint: `Map each order to a day first, with something odd such as -2 for <code>Returned</code>, then filter that out.`,
  solution: `type Text = List(int);
enum Status = Placed | Shipped int | Returned Text;
struct Order = { store: int, dollars: int, status: Status };

let orders = input "orders" : (int, Order);

let shipped = orders | filter((id, order : Order) ->
    order.status match (Placed (_ -> 0), Shipped (_ -> 1), Returned (_ -> 0)));

output "shipped" = shipped | map((id, order : Order) -> (id, order.dollars));

output "on_the_way" = orders
    | map((id, order : Order) ->
        (id, order.status match (Placed (_ -> -1), Shipped (day -> day), Returned (_ -> -2))))
    | filter((id, day) -> (day, -2) ne);`, check: ['on_the_way'],
  extra: `orders (1, (1, 1, Placed))
orders (2, (1, 1, Returned("x")))
orders (3, (1, 1, Shipped(9)))` },

{ id: 'groups', part: 'Groups', title: 'One answer per key',
  text: `<p><code>min</code> gathers the rows that share a key and keeps the least value for each key. <code>collect</code> makes a list of the values instead.</p>
<p><code>count</code> looks at whole rows. It gives each row <code>x</code> once, as <code>(x, n)</code>, where <code>n</code> is how many there are. To count the sales of each store, first keep only the store. <code>distinct</code> gives each row once, without the number.</p>
<p><code>scale</code> goes the other way: it turns a row <code>(x, n)</code> into <code>n</code> copies of <code>x</code>. A sale of 40 at store 1 becomes 40 copies of store 1, so <code>scale</code> and then <code>count</code> give a total. DDIR does not write the copies out. It keeps one row, with 40 as its count.</p>
<p>A store with no sales has no answer. Store 3 sold nothing, so it gets no row, not even a zero.</p>`,
  program: `-- Rows are (store, dollars).
let sales = input "sales" : (int, int);

output "total"    = sales | scale | count;
output "orders"   = sales | map((store, _) -> store) | count;
output "cheapest" = sales | min;`,
  log: `sales (1, 40)
sales (1, 95)
sales (2, 15)
sales (2, 30)`, still: true,
  task: `There is no <code>max</code>. Add an output <code>"largest"</code> with each store’s largest sale.`,
  hint: `The largest value is the least one after you flip the signs. <code>dollars neg</code> is minus dollars.`,
  solution: `let sales = input "sales" : (int, int);

output "total"    = sales | scale | count;
output "orders"   = sales | map((store, _) -> store) | count;
output "cheapest" = sales | min;

output "largest" = sales
    | map((store, dollars) -> (store, dollars neg))
    | min
    | map((store, flipped) -> (store, flipped neg));`, check: ['largest'],
  extra: `sales (1, 5)
sales (1, 9)
sales (3, -2)` },

{ id: 'reduce', part: 'Groups', title: 'Write your own summary',
  text: `<p><code>min</code>, <code>collect</code>, <code>count</code> and <code>distinct</code> are short forms of <code>reduce</code>. It hands your code a key and the list of that key’s values, each with its count, in order. You give back a list of results, each with a count.</p>
<p>With <code>limit 2</code>, your code sees only the first two values.</p>
<p>Two more pieces: <code>let x = … in …</code> names a value inside a step, and <code>enlist</code> makes a list of one item.</p>`,
  program: `-- Rows are (store, dollars).
let sales = input "sales" : (int, int);

-- The two smallest sales of each store. Each value v comes with its count n.
output "smallest_two" = sales
    | reduce(limit 2, (store, vals) -> vals map ((v, n) -> (v, 1)));`,
  log: `sales (1, 40)
sales (1, 95)
sales (1, 60)
sales (1, 10)
sales (2, 15)`, still: true,
  task: `Add an output <code>"spread"</code> with each store’s largest sale minus its smallest.`,
  hint: `Drop the counts with <code>let xs = vals map ((v, n) -> v) in …</code>. Then <code>xs fold_max</code> and <code>xs fold_min</code> give the two ends, and the result is <code>(difference, 1) enlist</code>.`,
  solution: `let sales = input "sales" : (int, int);

output "smallest_two" = sales
    | reduce(limit 2, (store, vals) -> vals map ((v, n) -> (v, 1)));

output "spread" = sales
    | reduce((store, vals) ->
        let xs = vals map ((v, n) -> v) in
        ((xs fold_max, xs fold_min) sub, 1) enlist);`, check: ['spread'],
  extra: `sales (1, -5)
sales 2 * (1, 9)
sales (2, 4)` },

{ id: 'weights', part: 'Groups', title: 'Put numbers in the counts',
  text: `<p>A count can have more than one part. <code>scale</code> takes a row and a number, and multiplies the number into the row’s count. Give it several numbers in brackets, and the count has that many parts. Rows that then look the same are added together, so DDIR keeps one entry per store and not every sale.</p>
<p>Here each sale has the weight <code>(1, dollars)</code>. The two parts add up separately, which gives the number of sales and their total together. <code>reduce</code> then reads the weights back as ordinary values.</p>
<p>Store 2 has three sales. Their weights add up to <code>(3, 91)</code>.</p>`,
  program: `-- Rows are (store, dollars).
let sales = input "sales" : (int, int);

let tallies = sales
    | map((store, dollars) -> ((store, ()), (1, dollars)))
    | scale;                                       -- the weight is now (1, dollars)

output "count_and_sum" = tallies | reduce((store, vals) -> vals map ((_, weight) -> (weight, 1)));`,
  log: `sales (1, 10)
sales (1, 50)
sales (2, 20)
sales (2, 40)
sales (2, 31)`, still: true,
  task: `Add an output <code>"average"</code> with each store’s average sale, rounded down.`,
  hint: `Name the output with <code>let</code>, then map <code>(store, (count, total))</code> to <code>(store, (total, count) div)</code>.`,
  solution: `let sales = input "sales" : (int, int);

let tallies = sales
    | map((store, dollars) -> ((store, ()), (1, dollars)))
    | scale;

let both = tallies | reduce((store, vals) -> vals map ((_, weight) -> (weight, 1)));
output "count_and_sum" = both;
output "average" = both | map((store, (count, total)) -> (store, (total, count) div));`, check: ['average'],
  extra: `sales (1, 3)
sales (1, 4)
sales (7, 5)` },

{ id: 'join', part: 'Matches', title: 'Match rows by key',
  text: `<p><code>a | join(b)</code> pairs every row of <code>a</code> with every row of <code>b</code> that has the same key. The step you give it receives the key and the two values. Exactly equal keys match, so you often <code>map</code> first to put the right thing in the key.</p>
<p>Both of Ada’s orders match her one city. Cy has no orders, so nothing comes out for Cy. Counts multiply: a row that is there twice on one side and three times on the other matches six times.</p>`,
  program: `type Text = List(int);
let orders = input "orders" : (Text, int);    -- customer -> dollars
let people = input "people" : (Text, Text);   -- customer -> city

output "sales" = orders
    | join(people, (customer, (dollars, city)) -> (city, dollars));`,
  log: `people ("Ada", "Oslo")
people ("Bo", "Lima")
people ("Cy", "Lima")
orders ("Ada", 40)
orders ("Ada", 95)
orders ("Bo", 15)`, still: true,
  task: `Add an output <code>"by_city"</code> with the total dollars for each city.`,
  hint: `The rows of <code>sales</code> are already keyed by city. Name them with <code>let</code>, and use the name twice.`,
  solution: `type Text = List(int);
let orders = input "orders" : (Text, int);
let people = input "people" : (Text, Text);

let sales = orders
    | join(people, (customer, (dollars, city)) -> (city, dollars));

output "sales" = sales;
output "by_city" = sales | scale | count;`, check: ['by_city'],
  extra: `people ("a", "x")
people ("b", "x")
orders ("a", 3)
orders ("b", 4)
orders ("c", 5)` },

{ id: 'rules', part: 'Matches', title: 'Write matches as rules',
  text: `<p>Longer matches are easier to read as a rule. Name the parts of each row, and use the same name twice where values must agree. After <code>|-</code> comes the row to make.</p>
<p><code>?b(…)</code> keeps a row only if <code>b</code> has a match, and <code>!b(…)</code> keeps it only if <code>b</code> has none. <code>@gt(x, 20)</code> compares two values, and <code>@add(x, y, z)</code> computes <code>z</code>. An underscore means any value.</p>
<p>DDIR turns a rule into the same maps and joins you would write by hand. This notation is still an experiment, and may change.</p>`,
  program: `type Text = List(int);
let orders  = input "orders"  : (Text, int);    -- customer -> dollars
let people  = input "people"  : (Text, Text);   -- customer -> city
let blocked = input "blocked" : (Text, ());     -- customer

-- Large orders from customers who are not blocked, by city.
output "good" = orders(who, dollars) * people(who, city) * !blocked(who, _) * @gt(dollars, 20)
             |- (city, (who, dollars));`,
  log: `people  ("Ada", "Oslo")
people  ("Bo", "Lima")
people  ("Cy", "Lima")
orders  ("Ada", 40)
orders  ("Bo", 15)
orders  ("Bo", 60)
blocked ("Ada", ())`, still: true,
  task: `Add an output <code>"quiet"</code> with rows <code>(who, city)</code> for the people who have placed no orders.`,
  hint: `Start from <code>people(who, city)</code> and add one test with <code>!</code>.`,
  solution: `type Text = List(int);
let orders  = input "orders"  : (Text, int);
let people  = input "people"  : (Text, Text);
let blocked = input "blocked" : (Text, ());

output "good" = orders(who, dollars) * people(who, city) * !blocked(who, _) * @gt(dollars, 20)
             |- (city, (who, dollars));

output "quiet" = people(who, city) * !orders(who, _) |- (who, city);`, check: ['quiet'],
  extra: `people ("a", "x")
people ("b", "y")
orders ("a", 3)
orders ("a", 4)` },

{ id: 'missing', part: 'Matches', title: 'Keep the rows with no match',
  text: `<p>A join drops rows that match nothing. To keep them, make the matched rows and the unmatched rows, and add the two together. An <code>enum</code> says which is which, and <code>x inject Known</code> builds one of its forms.</p>`,
  program: `type Text = List(int);
enum Name = Known Text | Unknown;

let orders = input "orders" : (int, int);    -- customer -> dollars
let names  = input "names"  : (int, Text);   -- customer -> name

let matched   = orders(c, dollars) * names(c, name) |- (c, (dollars, name inject Known));
let unmatched = orders(c, dollars) * !names(c, _)   |- (c, (dollars, () inject Unknown));

output "orders" = matched + unmatched;`,
  log: `orders (1, 40)
orders (2, 15)
orders (2, 70)
names  (1, "Ada")`, still: true,
  task: `Add an output <code>"labels"</code> with rows <code>(customer, name)</code>, one per customer with an order. Use the text <code>"guest"</code> when there is no name.`,
  hint: `Get one row per customer first, with <code>map</code> and <code>distinct</code>. Then add up two rules, one with <code>names</code> and one with <code>!names</code>.`,
  solution: `type Text = List(int);
enum Name = Known Text | Unknown;

let orders = input "orders" : (int, int);
let names  = input "names"  : (int, Text);

let matched   = orders(c, dollars) * names(c, name) |- (c, (dollars, name inject Known));
let unmatched = orders(c, dollars) * !names(c, _)   |- (c, (dollars, () inject Unknown));

output "orders" = matched + unmatched;

let buyers  = orders | map((c, _) -> (c, ())) | distinct;
let named   = buyers(c, _) * names(c, name) |- (c, name);
let unnamed = buyers(c, _) * !names(c, _)   |- (c, "guest");
output "labels" = named + unnamed;`, check: ['labels'],
  extra: `orders (5, 1)
orders (5, 2)
orders (6, 3)
names (5, "Z")` },

{ id: 'functions', part: 'Matches', title: 'Name a piece and use it again',
  text: `<p>A <code>func</code> is a piece of program with its own inputs and outputs. The names in angle brackets stand for any shape, so one function works for many kinds of rows. <code>call</code> runs it, and <code>::</code> reads one of its outputs.</p>
<p>DDIR checks a function even if nothing calls it. Functions are also an experiment for now.</p>`,
  program: `type Text = List(int);

-- The rows on the left whose key is not on the right.
func unmatched<K, A, B> {
    input left  : (K, A);
    input right : (K, B);
    let present = right | map((k, _) -> (k, ())) | distinct;
    output rows = left - (left | join(present, (k, (a, ())) -> (k, a)));
}

let orders = input "orders" : (int, int);    -- customer -> dollars
let names  = input "names"  : (int, Text);   -- customer -> name

let nameless = call unmatched { left = orders, right = names };
output "orders_without_name" = nameless::rows;`,
  log: `orders (1, 40)
orders (2, 15)
names  (1, "Ada")
names  (3, "Cy")`, still: true,
  task: `Call the same function again to make an output <code>"names_without_order"</code>.`,
  hint: `Swap the two arguments, and give the result a new name.`,
  solution: `type Text = List(int);

func unmatched<K, A, B> {
    input left  : (K, A);
    input right : (K, B);
    let present = right | map((k, _) -> (k, ())) | distinct;
    output rows = left - (left | join(present, (k, (a, ())) -> (k, a)));
}

let orders = input "orders" : (int, int);
let names  = input "names"  : (int, Text);

let nameless = call unmatched { left = orders, right = names };
output "orders_without_name" = nameless::rows;

let idle = call unmatched { left = names, right = orders };
output "names_without_order" = idle::rows;`, check: ['names_without_order'],
  extra: `names (1, "a")
names (2, "b")
orders (1, 1)` },

{ id: 'loops', part: 'Loops', title: 'Repeat until nothing changes',
  text: `<p>Some questions need repetition: whom can I reach, by any number of links? In a <code>loop</code>, a <code>var</code> starts empty. In each round its <code>set</code> line computes it again from the last round, until a round changes nothing. The result is read from outside with <code>::</code>.</p>
<p>Places 2, 3 and 4 link in a circle. The search goes around once and finds nothing new, so it stops. That is the work of <code>distinct</code>. Without it, the count of each place on the circle would grow in every round.</p>
<p>A loop that never settles never finishes. This page gives up on it after a few seconds. Take out <code>| distinct</code> to see that happen.</p>`,
  program: `let links  = input "links"  : (int, int);   -- from -> to
let starts = input "starts" : (int, ());

let search = loop {
    var seen : (int, ());
    let next = seen | join(links, (from, ((), to)) -> (to, ()));
    set seen = starts + next | distinct;
};

output "reached" = search::seen;`,
  log: `starts (1, ())
links (1, 2)
links (2, 3)
links (3, 4)
links (4, 2)
links (6, 1)`, still: true,
  task: `Let the search follow each link in both directions.`,
  hint: `Before the loop, add the reversed links: <code>links + (links | map((a, b) -> (b, a)))</code>. Then join with that.`,
  solution: `let links  = input "links"  : (int, int);
let starts = input "starts" : (int, ());

let both = links + (links | map((a, b) -> (b, a)));

let search = loop {
    var seen : (int, ());
    let next = seen | join(both, (from, ((), to)) -> (to, ()));
    set seen = starts + next | distinct;
};

output "reached" = search::seen;`,
  extra: `starts (9, ())
links (8, 9)
links (7, 8)` },

{ id: 'distances', part: 'Loops', title: 'Shortest distances',
  text: `<p>Keep the least value per key in a loop, and you have shortest distances. A start is at distance 0, and each link adds its length.</p>
<p>Place 3 has a direct link of length 9, but the way through 2 is only 5 long. The loop finds the direct link first, and a later round replaces it.</p>
<p>There is no <code>var</code> line here. When the <code>set</code> line is enough to work out the shape, you can leave it out.</p>`,
  program: `let links  = input "links"  : (int, (int, int));   -- from -> (to, length)
let starts = input "starts" : (int, ());

let search = loop {
    let longer = dist | join(links, (from, (d, (to, length))) -> (to, (d, length) add));
    set dist = (starts | map((place, _) -> (place, 0))) + longer | min;
};

output "dist" = search::dist;`,
  log: `starts (1, ())
links (1, (3, 9))
links (1, (2, 2))
links (2, (3, 3))
links (3, (4, 1))`, still: true,
  task: `Count links and not lengths: make <code>dist</code> the least number of links from a start.`,
  hint: `Every link should add 1.`,
  solution: `let links  = input "links"  : (int, (int, int));
let starts = input "starts" : (int, ());

let search = loop {
    let longer = dist | join(links, (from, (d, (to, length))) -> (to, (d, 1) add));
    set dist = (starts | map((place, _) -> (place, 0))) + longer | min;
};

output "dist" = search::dist;`, check: ['dist'],
  extra: `starts (1, ())
links (1, (2, 5))
links (2, (3, 5))
links (1, (3, 50))` },

{ id: 'nested', part: 'Loops', title: 'A loop inside a loop',
  text: `<p>Which links lie on a circle, so that you can follow them and come back? This program finds out with two small loops inside a big one.</p>
<p>Each small loop gives every place the smallest number that can reach it. If the two ends of a link get different numbers, the link is on no circle, and the big loop drops it. The second small loop does the same with the links reversed. The big loop repeats until no more links drop out.</p>
<p>Places 1, 2 and 3 form one circle, and 4 and 5 another. The link between them, from 3 to 4, drops out.</p>`,
  program: `let links = input "links" : (int, int);   -- from -> to

-- Keep the links whose two ends are reached by the same smallest place, then turn them around.
func same_label {
    input links : (int, int);    -- the links to test
    input along : (int, int);    -- the links to follow
    let spread = loop {
        let start = links | map((_, to) -> (to, to));
        set label = start + (label | join(along, (_, (l, to)) -> (to, l))) | min;
    };
    let from_end = links | join(spread::label, (from, (to, l)) -> (to, (from, l)));
    let both     = from_end | join(spread::label, (to, ((from, l), m)) -> (to, (from, l, m)));
    output turned = both | filter((to, (from, l, m)) -> (l, m) eq) | map((to, (from, _, _)) -> (to, from));
}

let trimming = loop {
    let kept = links + dropped;
    let there = call same_label { links = links, along = kept };
    let back  = call same_label { links = links | map((a, b) -> (b, a)), along = there::turned };
    set dropped = back::turned - links;
};

output "on_a_circle" = trimming::kept;`,
  log: `links (1, 2)
links (2, 3)
links (3, 1)
links (3, 4)
links (4, 5)
links (5, 4)`, still: true,
  task: `Add an output <code>"one_way"</code> with the links that are on no circle.`,
  hint: `Subtract one collection from another with <code>-</code>.`,
  solution: null, solve: p => p + `\n\noutput "one_way" = links - trimming::kept;`, check: ['one_way'],
  extra: `links (1, 2)
links (2, 1)
links (2, 3)
links (3, 4)` },

{ id: 'changes', at: [2], part: 'Changing data', title: 'Now the data changes',
  text: `<p>Pause here. Every program so far described its answers for data that held still. Now the data moves, and the programs do not change at all. This is the finished program from “Match rows by key”.</p>
<p>In place of plain rows there is now a log. Each line has a time, an input, and a row to add (<code>+</code>) or remove (<code>-</code>). Click a time to see its lines in the log and the answers then. They are the answers the program gives for the rows that are there at that time.</p>
<p>At time 2 Ada moves: one row leaves and another arrives. Both of her orders move with her, and two totals change. What DDIR passes from step to step is the changes themselves, which are rows with counts such as 1 and -1.</p>`,
  program: of => of('join').solution,
  log: `0 people + ("Ada", "Oslo")
0 people + ("Bo", "Lima")
0 orders + ("Ada", 40)
0 orders + ("Bo", 15)
1 orders + ("Ada", 95)
2 people - ("Ada", "Oslo")
2 people + ("Ada", "Lima")`, horizon: [4],
  task: `This time, change the log. Bo’s order of 15 is cancelled at time 3.`,
  hint: `A cancelled order is a row that leaves: <code>3 orders - (…)</code>, with the row just as it came in.`,
  solutionLog: log => log + `\n3 orders - ("Bo", 15)` },

{ id: 'remember', at: [3], part: 'Changing data', title: 'What DDIR has to remember',
  text: `<p>This is the program from “One answer per key”. When a group changes, DDIR removes the group’s old answer and adds the new one. Groups that did not change say nothing.</p>
<p>At time 3 store 2’s cheapest sale is taken back, and the next cheapest takes its place. DDIR can only do that because it kept the other sales. So <code>reduce</code> and its short forms keep their input, arranged by key, and <code>join</code> keeps both of its inputs.</p>
<p>Not every step costs that much. <code>map</code>, <code>filter</code>, <code>flatmap</code> and <code>scale</code> keep nothing. The two uses of <code>count</code> here read rows that hold only the store, so they need one entry for each store and not one for each sale.</p>`,
  program: of => of('groups').program,
  log: `0 sales + (1, 40)
0 sales + (2, 15)
0 sales + (2, 30)
1 sales + (1, 95)
3 sales - (2, 15)`, horizon: [5],
  task: `Change the log again. At time 4, the sale of 95 at store 1 turns out to have been 60. Which answers change?`,
  hint: `There is no line for an edit. Remove the old row and add the new one, both at time 4.`,
  solutionLog: log => log + `\n4 sales - (1, 95)\n4 sales + (1, 60)` },

{ id: 'loop-changes', at: [2], part: 'Changing data', title: 'A loop that takes things back',
  text: `<p>This is the program from “Repeat until nothing changes”, on a log. Adding a link is the easy case: the search carries on from there.</p>
<p>The hard part is taking things back. Places 2, 3 and 4 link in a circle, and at time 2 the way into the circle is removed. Place 2 still has a link from 4, which has a link from 3, which has a link from 2. Follow the rule carelessly and they keep each other in. DDIR remembers the round in which each row appeared, so the whole circle leaves.</p>
<p>The answer at each time is still the one you would get by starting over with the rows of that time.</p>`,
  program: of => of('loops').program,
  log: `0 starts + (1, ())
0 links + (1, 2)
0 links + (2, 3)
0 links + (3, 4)
0 links + (4, 2)
1 links + (4, 5)
2 links - (1, 2)
3 links + (1, 5)`, horizon: [4],
  task: `Add an output <code>"cut_off"</code> with a row <code>(place, ())</code> for each place that has a link going out but cannot be reached.`,
  hint: `Get the places with <code>links | map((from, _) -> (from, ())) | distinct</code>. Give <code>search::seen</code> a name with <code>let</code>, and use it in a rule with <code>!</code>.`,
  solution: null, solve: p => p + `

let seen   = search::seen;
let places = links | map((from, _) -> (from, ())) | distinct;
output "cut_off" = places(p, _) * !seen(p, _) |- (p, ());`, check: ['cut_off'],
  extra: `0 starts + (1, ())
0 links + (2, 3)
1 links + (1, 2)
2 links - (1, 2)
3 links - (2, 3)` },

{ id: 'windows', at: [3], part: 'Time as data', title: 'Rows that expire',
  text: `<p><code>lift</code> reads a row’s time, and <code>delay</code> moves a row to a later one. Together they make a row leave by itself: send a copy into the future, and subtract it there.</p>
<p>The answers at times 3 and 5 change although nothing arrives then. No clock ticks inside the program, and no scan looks for old rows. The removals were scheduled when each row arrived.</p>
<p>This works because the log only adds rows. If a row were taken back early, its scheduled removal would still come, and its count would go below zero.</p>
<p>The double brackets in <code>(_, (_, (t)))</code> matter. A time is a list of parts, and here it has one part. <code>((t, 3) add)</code> builds a time again.</p>`,
  program: `let events = input "events" : (int, ());   -- a sensor that fired

-- A copy of each row, three steps later.
let expired = events | lift | delay((_, (_, (t))) -> ((t, 3) add)) | map((sensor, _) -> (sensor, ()));

let recent = events - expired;
output "last_three_steps" = recent | map((sensor, _) -> sensor) | count;`,
  log: `0 events + (1, ())
1 events + (1, ())
2 events + (1, ())
2 events + (2, ())
4 events + (2, ())`, horizon: [8],
  task: `Now watch for something that did <em>not</em> happen. Replace the program: read <code>"sent"</code> and <code>"paid"</code>, both <code>(int, ())</code> with an invoice number as the key, and output <code>"overdue"</code>, the invoices still unpaid two steps after they were sent.`,
  hint: `Make <code>due</code>, a copy of <code>sent</code> two steps later. Then keep the rows of <code>due</code> with no match in <code>paid</code>.`,
  taskLog: `0 sent + (70, ())
0 sent + (71, ())
1 paid + (70, ())
3 sent + (72, ())
4 paid + (71, ())`,
  solution: `let sent = input "sent" : (int, ());
let paid = input "paid" : (int, ());

let due = sent | lift | delay((_, (_, (t))) -> ((t, 2) add)) | map((invoice, _) -> (invoice, ()));
output "overdue" = due(invoice, _) * !paid(invoice, _) |- (invoice, ());`,
  extra: `0 sent + (1, ())
2 paid + (1, ())
3 sent + (2, ())
6 paid + (2, ())` },

{ id: 'rounds', at: [0], part: 'Time as data', title: 'See the rounds',
  text: `<p>Time is more than the number in the log. Inside a loop every change also has a round. This is the program for shortest distances again, with one line more. <code>lift</code> copies a row’s time into its value, so the output <code>"found"</code> shows the outside time and the round of every change.</p>
<p>Place 3 was first found at distance 9, over the direct link. One round later the way through 2 replaced it. The count of -1 marks the round when the old distance left.</p>`,
  program: `let links  = input "links"  : (int, (int, int));   -- from -> (to, length)
let starts = input "starts" : (int, ());

let search = loop {
    let longer = dist | join(links, (from, (d, (to, length))) -> (to, (d, length) add));
    set dist = (starts | map((place, _) -> (place, 0))) + longer | min;
    let found = dist | lift;
};

output "dist"  = search::dist;
output "found" = search::found;    -- place -> (distance, (time, round))`,
  log: `0 starts + (1, ())
0 links + (1, (3, 9))
0 links + (1, (2, 2))
0 links + (2, (3, 3))
0 links + (3, (4, 1))
1 links - (2, (3, 3))`, horizon: [2],
  task: `Add an output <code>"rounds"</code> with rows <code>(place, (distance, round))</code>, without the outside time.`,
  hint: `A row of <code>found</code> is <code>(place, (distance, (time, round)))</code>. One <code>map</code> takes it apart.`,
  solution: `let links  = input "links"  : (int, (int, int));
let starts = input "starts" : (int, ());

let search = loop {
    let longer = dist | join(links, (from, (d, (to, length))) -> (to, (d, length) add));
    set dist = (starts | map((place, _) -> (place, 0))) + longer | min;
    let found = dist | lift;
};

output "dist"  = search::dist;
output "found" = search::found;

output "rounds" = search::found | map((place, (d, (time, round))) -> (place, (d, round)));`, check: ['rounds'],
  extra: `0 starts + (1, ())
0 links + (1, (2, 5))
0 links + (2, (3, 5))
1 links + (1, (3, 50))
2 links - (1, (3, 50))` },

{ id: 'order', at: [0], part: 'Time as data', title: 'Do the promising work first',
  text: `<p>The loop in the last lesson wasted effort. It passed on a distance of 9 that was soon replaced. <code>delay</code> holds a row back to a later time. Give it a time with one part per level, <code>(0, round)</code>, and the row waits for that round.</p>
<p>The answer stays the same. The output <code>"steps"</code> counts the changes the loop made on the way: here every short hop improves on a long one, and each improvement is passed along again.</p>
<p>On large graphs this can decide whether a program is usable. It can also make some later edits slower.</p>`,
  program: `let links  = input "links"  : (int, (int, int));   -- from -> (to, length)
let starts = input "starts" : (int, ());

let search = loop {
    let longer = dist | join(links, (from, (d, (to, length))) -> (to, (d, length) add));
    set dist = (starts | map((place, _) -> (place, 0))) + longer | min;
    let changes = dist | lift | map((place, (d, time)) -> (place, d, time)) | distinct;
};

output "dist"  = search::dist;
output "steps" = search::changes | map(_ -> "changes in the loop") | count;`,
  log: `0 starts + (1, ())
0 links + (1, (2, 1))
0 links + (2, (3, 1))
0 links + (3, (4, 1))
0 links + (4, (5, 1))
0 links + (1, (3, 10))
0 links + (1, (4, 20))
0 links + (1, (5, 30))
0 links + (5, (6, 1))
0 links + (6, (7, 1))`, horizon: [1],
  task: `Hold each proposed distance <code>d</code> back to round <code>d</code>, so that short distances go first. The number of changes should drop.`,
  hint: `Add a step to the end of <code>longer</code>: <code>| delay((_, d) -> (0, d))</code>. The 0 leaves the outside time alone.`,
  solution: `let links  = input "links"  : (int, (int, int));
let starts = input "starts" : (int, ());

let search = loop {
    let longer = dist
        | join(links, (from, (d, (to, length))) -> (to, (d, length) add))
        | delay((_, d) -> (0, d));
    set dist = (starts | map((place, _) -> (place, 0))) + longer | min;
    let changes = dist | lift | map((place, (d, time)) -> (place, d, time)) | distinct;
};

output "dist"  = search::dist;
output "steps" = search::changes | map(_ -> "changes in the loop") | count;`,
  extra: `0 starts + (1, ())
0 links + (1, (2, 1))
0 links + (2, (3, 1))
0 links + (1, (3, 5))` },

{ id: 'previous', at: [2], part: 'Time as data', title: 'Remember the last step',
  text: `<p>Use <code>var</code> outside any loop, and its rounds are the steps of the log itself. The variable holds what its <code>set</code> line gave one step earlier. So <code>set before = price;</code> makes <code>before</code> yesterday’s prices.</p>
<p>That lets a program talk about change. <code>price - before</code> holds only what is new in this step, with a count of -1 on what just left. One step later it is empty again.</p>`,
  program: `let price = input "price" : (int, int);   -- item -> price

var before : (int, int);
set before = price;

output "before"      = before;
output "this_change" = price - before;`,
  log: `0 price + (1, 20)
0 price + (2, 8)
2 price - (1, 20)
2 price + (1, 25)
4 price - (2, 8)
4 price + (2, 5)`, horizon: [6],
  task: `Add an output <code>"raised"</code> with rows <code>(item, increase)</code>, present only in the step when an item’s price went up.`,
  hint: `Match <code>price(item, now)</code> with <code>before(item, old)</code>. Then <code>@gt(now, old)</code> tests and <code>@sub(now, old, up)</code> computes.`,
  solution: `let price = input "price" : (int, int);

var before : (int, int);
set before = price;

output "before"      = before;
output "this_change" = price - before;

output "raised" = price(item, now) * before(item, old) * @gt(now, old) * @sub(now, old, up)
               |- (item, up);`, check: ['raised'],
  extra: `0 price + (1, 1)
1 price - (1, 1)
1 price + (1, 4)
2 price - (1, 4)
2 price + (1, 2)` },

{ id: 'state', at: [1], part: 'Time as data', title: 'Build a table from commands',
  text: `<p>Inputs only add and remove rows. Often you get commands: set key 1 to this value, whatever it was before. A variable outside a loop can hold the table those commands build.</p>
<p>In each step, take the table from the last step, drop the keys being written, and add the new rows. The result is both the answer now and the table for the next step. The log never removes anything.</p>`,
  program: `let puts = input "puts" : (int, int);   -- set this key to this value

-- A command counts only in the step when it arrives.
var old_puts : (int, int);
set old_puts = puts;
let writes  = puts - old_puts | min;    -- two writes at once: the smaller wins
let touched = writes | map((k, _) -> (k, ()));

var table : (int, int);
let kept = table(k, v) * !touched(k, _) |- (k, v);
let now  = kept + writes;
set table = now;

output "table" = now;`,
  log: `0 puts + (1, 10)
0 puts + (2, 20)
1 puts + (1, 11)
3 puts + (1, 12)
3 puts + (3, 30)`, horizon: [5],
  task: `Add an input <code>"dels" : (int, ())</code>. A delete removes the key’s row from the table. If a put and a delete for one key arrive in the same step, the put wins.`,
  hint: `Find this step’s deletes the way <code>writes</code> does, with a second variable. A deleted key is a touched key, with nothing written back. Use <code>distinct</code> on <code>touched</code>, since a key can now be there twice.`,
  taskLog: `0 puts + (1, 10)
0 puts + (2, 20)
1 puts + (1, 11)
2 dels + (2, ())
3 puts + (1, 12)
3 dels + (1, ())
4 puts + (2, 21)`,
  solution: `let puts = input "puts" : (int, int);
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

output "table" = now;`,
  extra: `0 puts + (1, 1)
1 dels + (1, ())
1 dels + (2, ())
2 puts + (2, 5)
3 puts + (2, 6)
4 dels + (2, ())` },

{ id: 'life', at: [0], part: 'Time as data', title: 'A world that runs itself',
  text: `<p>A variable outside a loop can also feed on itself. This is Conway’s Game of Life. The log places five cells at time 0 and then says nothing. Each step computes the next board from the last one.</p>
<p>Every live cell sends one row to each square around it, itself included. A square is alive next if it received three rows, or if it received four and was alive. Click through the times, or press Play.</p>
<p>DDIR works only around the squares that change. A part of the board that has gone still takes no more work.</p>`,
  program: `let place = input "place" : ((int, int), ());   -- a live cell at (x, y)

var placed : ((int, int), ());
set placed = place;

var board : ((int, int), ());
let now = board + place - placed | distinct;

let near = now
    | flatmap((cell, _) ->
        (cell, [(-1,-1), (0,-1), (1,-1), (-1,0), (0,0), (1,0), (-1,1), (0,1), (1,1)]) cap_list
        map (((x, y), (dx, dy)) -> ((x, dx) add, (y, dy) add)))
    | count;

let three = near | filter((_, n) -> (n, 3) eq) | map((cell, _) -> (cell, ()));
let four  = near | filter((_, n) -> (n, 4) eq) | join(now, (cell, _) -> (cell, ()));
set board = three + four;

output "cells" = now;`,
  log: `0 place + ((1, 0), ())
0 place + ((2, 1), ())
0 place + ((0, 2), ())
0 place + ((1, 2), ())
0 place + ((2, 2), ())`, horizon: [32], view: 'cells',
  task: `The glider leaves the 8 by 8 board. Make the board wrap around, so that it comes back on the other side.`,
  hint: `Replace each new coordinate <code>c</code> with <code>((c, 8) add, 8) rem</code>, so that -1 becomes 7 and 8 becomes 0.`,
  solution: null, solve: p => p.replace('((x, dx) add, (y, dy) add)', '(' + ['x', 'y'].map(c => `(((${c}, d${c}) add, 8) add, 8) rem`).join(', ') + ')'),
  extra: `0 place + ((7, 7), ())
0 place + ((0, 7), ())
0 place + ((6, 7), ())` },

{ id: 'delta-joins', at: [0], part: 'Time as data', title: 'Join without storing the middle',
  text: `<p>A chain of joins stores every partial match, and that can be far more than the inputs hold. A delta join stores only the inputs. Each change to one input looks up the others as they were at that time.</p>
<p><code>half_join</code> does the lookup. It takes a lifted stream, and it does not react when the other side changes. So you write one path for each input. When both sides change at the same time, exactly one path must count the pair: one path looks up rows at <em>or before</em> its time (<code>0</code>), and the other only rows <em>strictly before</em> it (<code>1</code>).</p>
<p>This program has a bug. <code>"mistakes"</code> compares it with an ordinary join, and should always be empty.</p>`,
  program: `let orders = input "orders" : (int, int);   -- customer -> dollars
let people = input "people" : (int, int);   -- customer -> city

let from_orders = orders | lift
    | half_join(people, 0, (c, ((dollars, city), t)) -> (c, ((dollars, city), t)));
let from_people = people | lift
    | half_join(orders, 0, (c, ((city, dollars), t)) -> (c, ((dollars, city), t)));

-- Each match belongs at the later of the two times, which is t.
let delta = from_orders + from_people
    | delay((_, (_, t)) -> t)
    | map((c, (match_, _)) -> (c, match_));

output "matches"  = delta;
output "mistakes" = delta - (orders | join(people));`,
  log: `0 orders + (1, 40)
0 people + (1, 900)
1 orders + (1, 95)
2 people + (2, 901)
3 orders + (2, 15)
4 orders + (3, 60)
4 people + (3, 902)`, horizon: [5],
  task: `Fix the program so that <code>"mistakes"</code> is always empty.`,
  hint: `At time 0 both rows are new, and each path finds the other. Make one of the two paths strict.`,
  solution: null, solve: p => p.replace('half_join(orders, 0,', 'half_join(orders, 1,'),
  extra: `0 orders + (1, 1)
0 people + (1, 2)
1 orders - (1, 1)
1 people - (1, 2)
2 people + (1, 3)
2 orders + (1, 4)` },

{ id: 'two-times', at: [1, 1], part: 'Two kinds of time', title: 'When it happened, and when you knew', width: 2,
  text: `<p>Your bank sends a report with the payments of days 0, 1 and 2. Later reports correct it: a payment on day 1 was smaller, and one on day 0 was missed. Now there are two times, when something happened and which report told you. DDIR can run a program on both at once. Times are then pairs, <code>(report, day)</code>.</p>
<p>The grid has a square for each pair. Click one to ask: <em>going by this report, what was the balance on that day?</em> The answer counts the log rows in the shaded squares, above and to the left. Some pairs, such as (0, 1) and (1, 0), are not in any order, and DDIR does not need them to be.</p>
<p>The program says nothing about any of this. A correction is a row like any other.</p>`,
  program: `let payments = input "payments" : (int, int);   -- account -> dollars

output "balance" = payments | scale | count;`,
  log: `(0, 0) payments + (1, 100)
(0, 1) payments + (1, 50)
(0, 2) payments + (2, 70)
-- report 1: that payment was 20, not 50
(1, 1) payments - (1, 50)
(1, 1) payments + (1, 20)
-- report 2: a payment we missed
(2, 0) payments + (2, 30)`, horizon: [3, 3],
  task: `Add an output <code>"corrections"</code> with rows <code>(account, dollars)</code> for every row that came in after report 0.`,
  hint: `After <code>lift</code>, a row is <code>(account, (dollars, (report, day)))</code>. Filter on the report, then drop the time.`,
  solution: `let payments = input "payments" : (int, int);

output "balance" = payments | scale | count;

output "corrections" = payments | lift
    | filter((_, (_, (report, day))) -> (report, 0) gt)
    | map((account, (dollars, _)) -> (account, dollars));`, check: ['corrections'],
  extra: `(0, 1) payments + (1, 1)
(1, 1) payments + (1, 2)
(2, 1) payments + (1, 3)
(3, 1) payments - (1, 3)` },

{ id: 'two-times-loop', at: [1, 2], part: 'Two kinds of time', title: 'Every history of a loop', width: 2,
  text: `<p>This is the program from the lesson on loops, letter for letter. With two times it answers for every pair: going by this report, what could be reached on that day?</p>
<p>Report 1 says that the link from 2 to 3 closed on day 1. The answers going by report 0 stand as they were. The corrected history sits below them.</p>
<p>Inside the loop, each change now has three times: two from the log, and the round. DDIR does not treat any number of them as special, so you can have three kinds of time outside and loops within loops.</p>`,
  program: `let links  = input "links"  : (int, int);   -- from -> to
let starts = input "starts" : (int, ());

let search = loop {
    var seen : (int, ());
    let next = seen | join(links, (from, ((), to)) -> (to, ()));
    set seen = starts + next | distinct;
};

output "reached" = search::seen;`,
  log: `(0, 0) starts + (1, ())
(0, 0) links + (1, 2)
(0, 0) links + (2, 3)
(0, 1) links + (3, 4)
(0, 2) links + (4, 5)
-- report 1: this one closed on day 1
(1, 1) links - (2, 3)
-- report 2: a link we missed
(2, 2) links + (1, 4)`, horizon: [3, 3],
  task: `Let every change to a link take effect one day later, whichever report it came in.`,
  hint: `Use <code>lift</code> and <code>delay</code> as in “Rows that expire”, on the second part of the time only: <code>delay((_, (_, (report, day))) -> (report, (day, 1) add))</code>. This time there is nothing to subtract.`,
  solution: `let links  = input "links"  : (int, int);
let starts = input "starts" : (int, ());

let open = links | lift
    | delay((_, (_, (report, day))) -> (report, (day, 1) add))
    | map((from, (to, _)) -> (from, to));

let search = loop {
    var seen : (int, ());
    let next = seen | join(open, (from, ((), to)) -> (to, ()));
    set seen = starts + next | distinct;
};

output "reached" = search::seen;`,
  extra: `(0, 0) starts + (1, ())
(0, 0) links + (1, 2)
(1, 1) links + (2, 3)
(2, 1) links - (1, 2)` },

{ id: 'rewrite-history', at: [1, 1], part: 'Two kinds of time', title: 'Rerun history after a correction', width: 2,
  text: `<p>A variable outside a loop moves along the <em>last</em> time only. With two times, that means it carries a value from one day to the next within one version of history.</p>
<p>Here fruit arrives, and half of the stock spoils each night. Report 1 says that the delivery on day 0 was larger, so every later day changes too, because each day starts from the one before. DDIR works out the corrected history and keeps the first version.</p>
<p>Click down a column to see how the view of one day changed. Click along a row to follow one version of history.</p>`,
  program: `let deliveries = input "deliveries" : (int, int);   -- fruit -> boxes

var earlier : (int, int);
set earlier = deliveries;
let today = deliveries - earlier;       -- only what arrives on this day

var overnight : (int, int);
let stock = overnight + today | scale | count;
set overnight = stock | map((fruit, boxes) -> (fruit, (boxes, 2) div));

output "stock" = stock;`,
  log: `(0, 0) deliveries + (1, 40)
(0, 2) deliveries + (1, 10)
-- report 1: 80 boxes, not 40
(1, 0) deliveries - (1, 40)
(1, 0) deliveries + (1, 80)
-- report 2: a delivery we missed
(2, 1) deliveries + (2, 16)`, horizon: [3, 4],
  task: `Sell up to 5 boxes of each fruit at the end of each day, before the rest is halved. Stock never goes below zero.`,
  hint: `Sold down, the stock is <code>((boxes, 5) sub, 0) max</code>. Halve that.`,
  solution: `let deliveries = input "deliveries" : (int, int);

var earlier : (int, int);
set earlier = deliveries;
let today = deliveries - earlier;

var overnight : (int, int);
let stock = overnight + today | scale | count;
set overnight = stock | map((fruit, boxes) -> (fruit, (((boxes, 5) sub, 0) max, 2) div));

output "stock" = stock;`,
  extra: `(0, 0) deliveries + (1, 9)
(1, 1) deliveries + (1, 30)` },

{ id: 'your-own', part: 'Your own', title: 'Write your own program',
  text: `<p>Everything here runs in your browser, so nothing can break. Change the program and the log below as you like. The program that is there now combines a rule, a loop, a join and a sum. A card is on hold if it was reported stolen or is linked to a card on hold, and we want the spending on held cards at each store.</p>
<p>Choose one or two times, and how far the log should run.</p>`,
  program: `let purchases = input "purchases" : (int, (int, int));  -- card -> (store, dollars)
let links     = input "links"     : (int, int);         -- card -> linked card
let reports   = input "reports"   : (int, ());          -- cards reported stolen

let linked = links + (links | map((a, b) -> (b, a)));   -- a link works both ways

let spread = loop {
    var held : (int, ());
    let caught = held | join(linked, (_card, ((), other)) -> (other, ()));
    set held = reports + caught | distinct;
};

let risky = purchases
    | join(spread::held, (_card, ((store, dollars), ())) -> (store, dollars));

output "held"    = spread::held;
output "at_risk" = risky | scale | count;`,
  log: `0 purchases + (1, (10, 40))
0 purchases + (2, (11, 60))
0 purchases + (3, (11, 25))
0 links + (1, 2)
0 links + (2, 3)
1 reports + (1, ())
2 purchases + (3, (10, 100))
3 reports + (3, ())
4 reports - (1, ())
5 links - (2, 3)`, horizon: [6], free: true },
];
for (const l of LESSONS) {
  if (typeof l.program === 'function') l.program = l.program(id => LESSONS.find(x => x.id === id));
  if (l.solve) l.solution = l.solve(l.program);
  if (l.solutionLog) l.solutionLog = l.solutionLog(l.log);
  if (l.still) l.horizon = [0];
  l.width ??= 1;
}

// What to run to check a reader's work on a lesson's task: their program on two logs, or for a
// task about the log, their log just once.
function checks(l, program, log) {
  const answer = log => ({ program: l.solution ?? l.program, log, names: l.check });
  return l.solutionLog ? [{ program, log, answer: answer(l.solutionLog) }] : [l.taskLog ?? l.log, l.extra].map(log => ({ program, log, answer: answer(log) }));
}
