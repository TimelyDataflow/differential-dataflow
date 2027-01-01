# The DDIR language

DDIR programs describe collections that change over time, and the server keeps every collection up to date as its inputs change.
This reference describes the current language.
The [decision log](DECISIONS.md) records why the language and runtime work this way.
For worked examples of the idioms that make programs fast or correct, see the [recipes](examples/recipes/README.md).
For the commands that load programs, feed them and read them, see the [server reference](server/README.md#server-command-reference).

## A first program

```
-- Total sales per store, kept current as sales and refunds arrive.
feed 0 as sales : (int, int);    -- (store, amount)

output total = sales
    | scale     -- the row is `store`, and `amount` multiplies its diff
    | count;    -- the sum of each store's diffs
```

A session loads it, feeds rows at times, closes those times, and reads the result:

```
load sum from examples/recipes/sum.ddp
feed sum 0 1 val=5 time=0
feed sum 0 2 val=40 time=0
seal sum 0 1
peek sum::total
```

Later feeds at later times update `total`; nothing is recomputed from scratch.
This program is the [`sum`](examples/recipes/sum.ddp) recipe.

## Collections

A collection is a multiset of rows that changes over time.
A row can have any shape.
`map`, `flatmap`, `filter`, `join_function`, `delay`, `+`, `distinct` and `count` take rows of any shape.
The operators that read or build an index need rows that are `(key, value)` pairs: `arrange`, `join`, `half_join` and the reductions `min`, `collect` and `reduce`.
So do `lift` and `scale`, which read the value, and each program `output`, which is published as an index.
Write `map(x -> (x, ()))` to use a whole row as the key.
Each update carries a row, a time and a diff. Inputs and published outputs use signed integer diffs.
Inside a program, a diff can also be a nonempty tuple of diffs. Addition and negation act field by field.
A row is present when any field of its accumulated diff is nonzero.

Operators that group rows, such as `join`, `reduce` and `min`, group them by key.
When the whole row should be the key, use the unit value: `((a, b), ())` is a row keyed by the pair `(a, b)`.

Any row of exactly two fields is a key and a value, whatever its fields are called.
With `struct Cell = { row: int, col: int }`, `cells | min` gives the least `col` in each `row`.
With one field, or three or more, `cells | min` is an error, as those rows have no key.

### Shapes

Every collection has a shape, such as `int` or `(key_shape, val_shape)`.
A `feed` whose rows are not pairs takes each row as the key, with no value.
An output's rows must be pairs, so an input that a load binds to an output must declare a pair, such as `(int, ())`.

| Shape | Meaning |
|---|---|
| `int` | a signed 64-bit integer |
| `float` | a 64-bit float |
| `()` | unit, the tuple of no fields |
| `(a, b, ...)` | a tuple |
| `List(a)` | a list; a string is `List(int)` of its UTF-8 bytes |
| `Option(a)`, `Result(a, b)` | the built-in sums |
| a declared name | an `enum`, `struct` or `type` declared in the program |

`(int, int)` is keyed by the first integer with the second as its value.
`((int, int), ())` is keyed by both, with a unit value.

Parentheses always build a tuple: `(int)` is a tuple of one `int`, and `(x)` is a tuple of one value.
Write `int` and `x` where you mean the value itself; the two are different shapes, and mixing them is a shape error.

### Declarations

```
enum Name = Known List(int) | Unknown;     -- a sum type; a variant's payload is () when omitted
type Pair = (int, int);                    -- an alias, erased before planning
struct Person = { id: int, city: int };    -- a tuple whose fields have names
```

Types are global to the program, may appear in any order, and cannot be recursive.
A `type` alias names the same shape inside lambdas, including the fields of an aliased struct.

### Structs

A struct is a tuple whose fields have names.
The names are erased when the program is parsed, so a program that uses them is the program written with positions.
`Person` as a shape is `(int, int)`, its fields' shapes in declared order, which is also the order rows sort in.

```
struct Person = { id: int, city: int };
struct Post = { author: Person, likes: int };
feed 0 as people : (int, Person);
feed 1 as posts : (int, Post);
let by_city = people | map((k, p : Person) -> (p.city, p.id));
let liked = posts(post, Post { author = Person { id, .. }, likes }) * people(id, Person { city, .. })
          |- (city, likes);
```

In a lambda, `.f` reads field `f` of a value known to be a struct: a name bound by an ascribed pattern (`p : Person`), a field declared as a struct (`m.author.city`), or a name bound by a struct pattern.
`Person { id = e1, city = e2 }` builds a struct, and `Person { id, city = c, .. }` takes one apart: a bare field binds a name, and `..` stands for the fields not named.
A join fragment takes a struct apart with the same pattern, as the tuple of its fields with `_` for those `..` skips.

## Statements

| Statement | Meaning |
|---|---|
| `feed x : shape;` or `feed label as x : shape;` | bind a writable [port](#inputs) as `x` |
| `input x : shape;` or `input label as x : shape;` | read an [arrangement](#inputs) as `x`, or declare a function parameter |
| `let x = expr;` or `let x : shape = expr;` | name a collection, optionally specifying the shape of its rows |
| `output x = expr;` or `output x : shape = expr;` | bind `x` and publish it as `PROGRAM::x` or return it from a function |
| `let name = region { ... };` | group a computation at the enclosing time |
| `let name = loop { ... };` | add a round coordinate and iterate to a fixed point (see [Iteration](#iteration)) |
| `let name = call f { arg = expr, ... };` | bind the named outputs of a [collection function](#collection-functions-experimental) |
| `name: { ... }` | another spelling of a loop |
| `var x;` or `var x : shape;` | optionally declare a feedback variable and its row shape |
| `set x = expr;` | feed `expr` back as `x` with the same diffs (see [Iteration](#iteration)) |
| `enum ...;`, `type ...;` | declare types |

A `--` starts a comment to the end of the line, inside lambdas too.
Within a scope, statement order does not matter and each name has one definition.
A `let` or `output` binds its result throughout the scope.
A program publishes an [index](#arrangements-and-inspection), so if `expr` supplies rows, `output x = expr;` binds `x` to `expr | arrange`.
A function output binds the result as it stands, either rows or an index.
Only a program or function root can declare outputs.

DDIR checks a declared `let` or `output` shape against the inferred row shape.
Declare one to say what you expect, and to have a mistake reported by the name of the collection:

```ddp
feed sales : (int, (int, int));
let totals : (int, int) = sales | map((store, (_, dollars)) -> (store, dollars));
```

A `let` that names a region, a loop or a call takes no shape, because each may hold several collections.

The reserved words are `let`, `var`, `set`, `output`, `type`, `enum`, `struct`, `input`, `feed` and `import`.
The words of the operators, such as `count` and `join`, are ordinary names wherever an operator cannot be, so `output count = rows | count;` is fine.

A name is letters, digits and `_`, in any script, and does not start with a digit: `person_by_city`, `数量`, `α`.
Case matters.
A letter that Unicode can write in two ways, such as `é`, is one letter, in programs and in the names clients send.
`_` alone is a wildcard, not a name, and a name cannot hold an invisible character, such as a joiner.
There are no quoted names.

### Inputs

At the program root, `feed` opens a private port for updates from the client.
Use its label with the server's `feed` and `seal` commands.
An `input` reads a published arrangement.
Bind its label at load time, as in `load p from p.ddp edges=graph::edges`.
The two shapes must match.
The program can use the index regardless of which arrangement you choose.

Both declarations have a label for the outside world and a name for use inside the program.

```ddp
input edges : (int, int);
input person_by_city as residents : (int, int);
feed 0 as roots : (int, ());
```

The name is the label unless `as` gives another.
Only the name is bound, so `person_by_city` is still free for an output or a `let`.
Clients, loads and calls use the label, and never see the name.
A label may be a number, except in a function, and then needs a name.

Declare each label once, with the shape of its rows, in any order.
A function declares its parameters with `input` and takes rows or an index from each argument.
Only a program can declare a `feed`.
Then use the name wherever a collection can be.

### Sources

A source names a collection in the program.
A program does not name the traces it reads.

A bare name must be local.
To read a child scope, prefix the binding with the child's name.
To read outside the current scope, start at the nearest scope enclosing both the reader and the definition.
Write `::` for the root when reading it from another scope.
Within a function, `::` names the root of the function body.

Suppose `left` and `right` are children of `outer`, and `inner` is a child of `right`.

| Source in `right` | Where `x` is defined |
|---|---|
| `x` | `right` |
| `inner::x` | `inner` |
| `outer::x` | `outer` |
| `outer::left::x` | `left` |
| `::x` | the root |

If `left` and `outer` are loops, `outer::left::x` reads the fixed point of `left` for each round of `outer`.
A path cannot leave a scope and descend back into it.
A scope cannot shadow an ancestor or a sibling of any ancestor.

Use the same rule in join fragments and call arguments.
For example, in `right`, write `outer::left::x(k, v)` to read `x` from `left`.
From `outer` itself, write `left::x(k, v)`.

### Collection functions (experimental)

A `func` names a collection computation with named inputs and outputs.
Here both inputs must have the same key shape `K`.
Their value shapes `A` and `B` can differ.

```ddp
func pair_up<K, A, B> {
    input left : (K, A);
    input right : (K, B);

    output pairs = left | join(right);
    output counts = pairs | map((k, _) -> k) | count;
}

feed 0 as people : (int, int);
feed 1 as addresses : (int, List(int));
let matches = call pair_up { left = people, right = addresses };
output pairs = matches::pairs;
output counts = matches::counts;
```

The function uses its own output `pairs` to compute `counts`.
The join runs once even when the caller reads both outputs.

DDIR checks the definition even if no one calls it.
Each type parameter stands for an opaque shape.
The body can pair two values of shape `A`, but cannot assume that `A` is itself a pair or an integer.
Each parameter must occur in an input.
Omit the angle brackets for a function with concrete inputs.

After `call`, supply one collection expression per named input, in any order.
Argument expressions use the caller’s bindings.
DDIR matches the arguments against the declared shapes and infers the output shapes.
Here `matches::pairs` has shape `(int, (int, List(int)))` and `matches::counts` has shape `(int, int)`.
Only the named outputs are visible to the caller.
A function's outputs are not published, so their rows can have any shape:

```ddp
func endpoints<N> {
    input edges : (N, N);
    output nodes = (edges | map((a, _) -> a)) + (edges | map((_, b) -> b)) | distinct;
}
```

A function can call other functions and cannot capture collections from its caller.

Each call expands to a region at the caller's time.
Use an explicit `loop` inside the function for feedback.
Recursive calls and feedback at the function root are rejected.
For now, let DDIR infer any loop variable whose shape involves a type parameter.
The prototype excludes `lift`, `delay`, `join_function`, and `half_join` throughout the body.
`scale` works inside functions because it does not need to know the timestamp width.
An argument's diffs must be integers, so `count` rows whose diffs are tuples before you pass them.

Run `ddir-plan --emit-ddp-stage parsed` to see the definitions and calls, or `ddir-plan --emit-ddp` to see the expanded plan.
See [pairs.ddp](examples/programs/functions/pairs.ddp) for this example and [reach.ddp](examples/programs/functions/reach.ddp) for one traversal applied to two vertex shapes.

## Operators

An expression is a source followed by operator stages: `source | op | op`.
`+ b` and `- b` are stages too, and each stage applies to everything to its left: `a | map(f) + b | distinct` is `((a | map(f)) + b) | distinct`.
To add a whole pipeline, parenthesize it.

Each operator's per-row logic is a lambda, written `(pattern -> body)`; see [Lambdas](#lambdas).

Each group of operators below has one reference form, and the other operators in the group are sugar for it.
A sugar's expansion is shown next to it, and writing the expansion gives the same result.

### Linear operators

The reference form is `join_function(x -> list)`.
For each input row `x`, the lambda supplies a `List` of `(row, time, diff)` updates.
Each output time is the coordinate-wise maximum of the two times, and each output diff is the product of the two diffs.
At least one diff must be an integer, which scales each field of the other.
The `time` is a tuple with one integer per [time coordinate](#time-and-scopes).
A zero leaves that coordinate unchanged.
The expansions below assume a single coordinate and a scope where `join_function` is allowed.

| Sugar | Expansion |
|---|---|
| `map(x -> y)` | `join_function(x -> (y, (0), 1) enlist)` |
| `filter(x -> mask)` | `join_function(x -> (mask, (x, (0), 1)) enlist filter)` |
| `flatmap(x -> rows)` | `join_function(x -> rows map (r -> (r, (0), 1)))` |
| `scale` | `join_function((x, r) -> (x, (0), r) enlist)` |
| `negate` | `join_function(x -> (x, (0), -1) enlist)` |
| `delay((k, v) -> t)` | `join_function((k, v) -> ((k, v), t, 1) enlist)` |

A `filter` keeps the rows where `mask` is a nonzero `int`.
At greater widths, replace `(0)` with a tuple of zeros, such as `(0, 0)` one loop down.

The `scale` operator takes `(x, r)` to the row `x`, of any shape, at the same time and multiplies the diff by `r`.
For example, retracting two copies of `((k, v), 3)` retracts six copies of `(k, v)`.

To maintain a count and a sum in one arrangement, give each value `v` the weight `(1, v)` and count the keys.

```
feed 0 as rows : (int, int);
output totals = rows | map((k, v) -> (k, (1, v)))
    | scale
    | count;
```

Replacing a 5 with a 12 changes the pair by `(0, 7)`. The sum still changes when the count stays fixed.
Use `count` or `reduce` to return to integer diffs before a join, a half join or publication.

For any row shape, `delay(x -> t)` expands to `join_function(x -> (x, t, 1) enlist)`.
Subtract a delayed copy to retract rows after a fixed time ([`retention`](examples/recipes/retention.ddp)).
Inside a loop, use `delay` to order work ([`connected_components`](examples/recipes/connected_components.ddp), [`shortest_paths`](examples/recipes/shortest_paths.ddp)).

`a + b` is the union of two collections, adding diffs.
It is its own operator, as it reads two inputs, and `a - b` is sugar for `a + (b | negate)`.

The operators in this group are functions of data: a result at time `t` depends only on the input's rows at `t`, not on when they arrived.

### Joins

The reference form is `join(other)`.
For each key it pairs every row `(k, v1)` on the left with every row `(k, v2)` on the right, giving `(k, (v1, v2))`, and multiplies their diffs.

| Sugar | Expansion |
|---|---|
| `join(other, (k, (v1, v2)) -> (k2, v3))` | `join(other) \| map((k, (v1, v2)) -> (k2, v3))`, without building the joined rows |

[Join fragments](#join-fragments) expand into ordinary pipeline operators.

#### Join fragments

A join fragment is an experimental shorthand for a pipeline.
Read the atoms separated by `*` from left to right.

```
let revenue = orders(o, (c, _)) * customer(c, (_, n)) * nation(n, (name, r))
            |- (name, o);
```

A plain atom `collection(key, value)` matches its value against a pattern.
A fresh variable binds, a repeated variable or a literal tests equality, and `_` accepts anything.
The first atom also matches its key.
Each later plain atom looks up a key built from earlier bindings, as `customer` uses `c` from `orders`.
That key must use at least one bound variable and can include literals, tuples and variants.
It cannot introduce a variable or use `_`.

Put selective atoms first.
End the fragment with `|- (key, value)`, two corgi expressions over the bindings.
When the expansion ends in a join, the parser puts this head in the join's projection.
The pipeline can continue after the closing parenthesis.

Write `a(k, v) * !b(k, _) |- (k, v)` to keep rows of `a` whose key is absent from `b`.
Write `a(k, v) * ?b(k, _) |- (k, v)` to keep rows whose key is present in `b`.
Both tests run where written and preserve the weight of each surviving row.
They match patterns on both key and value, including wildcards, literals and variants.
A match needs a row with nonzero count.
Each test must mention at least one variable and all its variables must already be bound.
The parser uses one presence row per matched key for either test.
A semijoin joins against that set, and an antijoin subtracts the rows from that same join.
A plain atom multiplies the weights and acts as a semijoin when its matching rows already form a set with one row per matched key.
When the test matches the entire key and leaves the value unrestricted, it reads the tested collection's key arrangement directly.
When that collection is a `distinct` of unit values, it is already the set, and the optimizer drops the set's reduce.

Write `@eq(a, b)`, `@ne(a, b)`, `@lt(a, b)`, `@le(a, b)`, `@gt(a, b)`, or `@ge(a, b)` to compare two arguments.
Write `@add(a, b, c)`, `@sub(a, b, c)`, or `@mul(a, b, c)` to compute `c` from `a` and `b`.
With all three arguments bound, those relations test whether the result equals `c`.
An input argument is a bound variable or a literal.
A new variable is allowed only in the result position of arithmetic.
These relations accept no wildcards.
Prefix a test with `!`, as in `!@eq(a, b)`, to keep the rows where it is false.
Every argument of a negated relation must be bound.
The parser adds a computed field where written and puts a test as early as its arguments allow, with one exception.
If the first two atoms join directly on the same unrestricted key, tests on the first atom wait until after the join.
For example, `a(k, v) * @lt(v, 5) * b(k, w) |- (v, w)` can use the index on `a` before filtering.
Neither form needs its own arrangement.

### Reductions

`reduce((k, vals) -> out)` groups rows by key and indexes the result by the same key.
For each changed key, `vals` lists all present values in order, each once with its net diff.
With `reduce(limit n, (k, vals) -> out)`, only the first `n` values reach the lambda, regardless of their diffs.
`out` lists the whole result for `k`.
Both lists hold `(value, diff)` pairs.
Input diffs may be tuples.
Output diffs must be integers and add for equal values.
An empty group or an empty `out` gives no rows.

| Sugar | Groups by | Result | Expansion |
|---|---|---|---|
| `min` | key | least present value | `reduce(limit 1, (k, vals) -> (vals head .0, 1) enlist)` |
| `collect` | key | sorted list with repetitions | `reduce((k, vals) -> (vals map ((v, d) -> (v, (0, d) range) cap_list map ((v, _) -> v)) flatten, 1) enlist)` |
| `count` | whole row | row and its net diff | `map(x -> (x, ())) \| reduce((x, vals) -> vals map ((_, d) -> (d, 1)))` |
| `distinct` | whole row | each present row once | `map(x -> (x, ())) \| reduce((x, vals) -> vals map ((v, _) -> (v, 1))) \| map((x, ()) -> x)` |

`min` and `collect` read the input index by key where there is one.
`collect` requires integer diffs.
It repeats each value by its positive count and skips negative counts.
A key with only negative diffs gives an empty list.
A key whose values all cancel gives no row.

`count` and `distinct` take rows of any shape.
`count` indexes by the whole row and its count can be a tuple.
To count rows per key, write `map((k, _) -> k) | count`.

`distinct` drops the index in its final `map`.
A change to one row reads no others.
The optimizer can reuse the index when a reader makes the row the key again, as in `distinct | map(x -> (x, ())) | join(..)`.
When the rows are `(k, ())`, it groups them by `k` instead, and a reader by `k` shares that index.
For other rows, write `reduce((k, vals) -> vals map ((v, _) -> (v, 1)))` to have the same rows indexed by `k`.

To sum the integer values of each key, write `scale | count`: `scale` leaves the key as the row, with its diff multiplied by the value, and `count` adds up the diffs, as [`sum`](examples/recipes/sum.ddp) does.
A row whose diffs sum to zero is not present, so a total of zero is absent.
There is no `max` or top-k operator; negate the value and use `min` or `reduce(limit n, ...)`, through a tree of groups for large inputs ([`top_k`](examples/recipes/top_k.ddp)).

### Operators that read time

These operators are not functions of data alone: their results depend on the times at which rows arrived, and not only on the rows present at each time.
None of them is sugar.

| Operator | Result |
|---|---|
| `lift` | each value paired with its row's time: `(k, (v, t))` |
| `half_join(other, strict)` | for a lifted stream `(k, (v1, t))`: each update meets `other`'s rows `(k, v2)` whose times come before its own (strictly when `strict`, a bool written `0` or `1`, is `1`), giving `(k, ((v1, v2), t2))` at the update's time, where `t2` is the later of the two times, coordinate by coordinate; `other`'s own changes produce nothing |
| `half_join(other, strict, f)` | `half_join(other, strict) \| map(f)`, without building the joined rows |

`half_join` is the building block of delta joins, which never build the intermediate results of a multiway join; see the [`triangles`](examples/recipes/triangles.ddp) recipe.
A loop's round is the last coordinate of `lift`'s time.
`lift` with `delay` makes an input row count at its own time only ([`upsert`](examples/recipes/upsert.ddp)).

### Host operators

A program embedding DDIR can add reductions that it keeps current in its own way.
It registers them by name with `operator::register`, which also registers the function each one computes.

| Operator | Result |
|---|---|
| `host f` | the same rows as `reduce((k, vs) -> (k, vs) call f)`, kept current by the operator `f` |

An operator reads one collection of rows `(k, v)` with integer diffs, at the shapes it was made for.
One that is about several collections reads their union, tagged:

```
enum Row = Document (int, List(int)) | Query (int, (List(int), int));
let rows = (documents | map((k, v) -> (k, v inject Document))) + (queries | map((k, v) -> (k, v inject Query)));
output top = rows | host text_search;
```

`host f` needs times of exactly one coordinate.
By default that is the root of a program and the `region`s there, but not a loop, which adds a coordinate.
The `reduce` can stand anywhere.
It may do far more work, as it starts again from all of a key's rows whenever one of them changes.
DDIR never exchanges one for the other, except in the programs that `explain` makes.

A program can be parsed and printed without its operators, but not validated or run.
See `operator.rs` for the interface, and `operator::check` to test an operator.

### Arrangements and inspection

| Operator | Result |
|---|---|
| `arrange` | a fresh index of the collection by key |
| `inspect("tag")` | the collection unchanged, with its updates printed to the server's stdout |

Both inputs of `join`, the lookup side of `half_join`, the input of `reduce` and each program output require an index.
Lowering inserts an `arrange` for each such use of rows.
For example, if `rows` is a feed, `rows | join(rows)` gets two input indexes before optimization.

A program `input`, an `arrange` and a `reduce` supply indexes.
A [path](#sources) carries an index as long as it leaves no loop.
A `feed`, a feedback variable and a result leaving a loop supply rows.
Other operators, including `inspect`, supply rows.
Shorthand supplies whatever its expansion does.

Lowering keeps every written `arrange`.
Each one left after optimization builds a fresh index, even on an indexed collection.

```
feed rows : (int, int);
output first = rows;
output low = first | min;
output copy = first | arrange;
```

Lowering inserts `arrange` for `first`.
The `min` reads that index and supplies its own for `low`.
With passes off, `copy` builds a separate index over the same rows as `first`.
The default passes remove the extra `arrange`, so `first` and `copy` share an index.
Use `ddir-plan --passes none` to inspect the unoptimized plan and `DDIR_PASSES=none` to run it on the server.

## Lambdas

A lambda runs `let pattern = input in body`, where `input` is what the operator reads: the row for a row-by-row operator, `(key, (left value, right value))` for a join, and `(key, vals)` for `reduce`.
The language is corgi's.

Patterns are names, `_`, and tuples of patterns, each optionally with a shape: `((src, dst), ())`, `(k, v : int)`.
Operators follow their operands: `(a, b) add`, `xs len`, `(mask, a, b) select`.
Stages chain by juxtaposition, `xs map (x -> (x, 1) add) fold_add`, so nothing needs parentheses for grouping.

| Form | Meaning |
|---|---|
| `x.0` | a tuple's field |
| `(a, b)`, `(a)`, `()` | a tuple, a one-field tuple, unit |
| `let p = e in body` | bind a value |
| `7`, `-3`, `2.5`, `"text"` | literals; a string is its `List(int)` of bytes |
| `[1, 2]`, `[(x, y), (y, x)]`, `[] : List(int)` | a list of expressions of the same shape |
| `xs map (x -> e)` | apply to each element |
| `(seed, xs) fold ((acc, x) -> e)`, `scan` | a fold, and its running form |
| `x inject Variant` | build a sum |
| `s match (A (x -> e1), B (y -> e2))` | take a sum apart |
| `s map_variant A (x -> e)` | change one variant |
| `(x, c) branch Option map_variant None (_ -> ())` | `Some(x)` when `c` is nonzero, else `None` |
| `x call name` | a host function, such as `fsqrt` or `bit_length` |
| `e : shape` | an ascription: `e` has this shape |

Each lambda has its own bindings.
A nested lambda cannot read a variable from an enclosing lambda.
To use `x` beside each element of `xs`, write `(x, xs) cap_list map ((x, v) -> ...)`.

### Scalar operations

Integers are signed 64-bit; arithmetic takes its kind from its operands, so `(1, 2.5) add` is a shape error.

| Group | Operations |
|---|---|
| arithmetic | `add sub mul div rem neg min max`; `to_float` |
| comparison | `eq ne lt le gt ge` give `int` 0 or 1, comparing any shapes in structural order, strings included |
| logic | `(a, b) and`, `or`, `xor` bitwise; `x and 255` masks; `(a, b, c) all`, `any` |
| choice | `(mask, then, else) select` |
| 64-bit words | `add_b64 sub_b64 mul_b64`; `shl_b64 k shr_b64 k rotl_b64 k rotr_b64 k` |
| lists | `len enlist append flatten range zip head get gather slices chunk k find cut adjacent filter sort dedup group sort_by sort_limit k transpose` |
| list reductions | `fold_add fold_mul fold_min fold_max fold_all fold_any`, and `scan_` of each |
| capture | `cap_list` pairs a context with every list element; `cap_sum` distributes one into every sum lane |
| checked forms | `try_get try_gather try_zip try_chunk` give a two-lane sum, whose second lane holds the rows the plain form would have lost something on |
| text | `split ","`, `parse_int` |
| other | `hash` (a stable 64-bit content hash), `unit` |
| host functions, by `call` | `fabs fsqrt fexp fln ffloor fceil fround fsin fcos ftan fpow fpowi fint fmin fmax`; `feq fne flt fle fgt fge` (IEEE comparisons); `bit_length` |

`zip`, `get` and `gather` read the zero of the element's shape past the end of a list, and `chunk` drops a short last piece; the `try_` forms report those cases.

## Time and scopes

A program loaded with `width=N` has root times of `N` integer coordinates, compared coordinate by coordinate.
The default width is one.
The width is fixed when the program is lowered.
At width zero there is exactly one time, `()`.
At width two, the command point `[5,0]` and its shorthand `5` both give the DDP tuple `(5, 0)` when lifted.
At width one, the same shorthand gives `(5)`.
The client advances a `feed`'s time with `seal`.
A read at time `t` is complete once every input it depends on, fed or bound, is past `t`.

A region groups statements into a named timely region.
Its bindings are available as `name::binding`.
The enclosing scope orders the region as a unit, so a cycle of ordinary dependencies across its boundary is an error.
A region keeps the same time as its parent.
Each loop adds a final coordinate for its round, even without feedback.

Follow a [path](#sources) from definition to use.
Drop the last coordinate for each loop left and append a zero for each loop entered.
Suppose the root has width one and `outer`, `left` and `right` in [Sources](#sources) are loops.
Reading `outer::left::x` in `right` takes updates from `(epoch, outer_round, left_round)` to `(epoch, outer_round, 0)`.

```
feed 0 as rows : (int, int);
let bundle = region {
    let low = ::rows | min;
    let traversal = loop {
        let scheduled = bundle::low | delay((_, d) -> (0, d)) | lift;
    };
};
output low = bundle::low;
output schedule = bundle::traversal::scheduled;
```

With a scalar root time, `low` has time `(epoch)` and `scheduled` observes `(epoch, round)`.
Publishing `low` reuses the index built by `min`.
The loop drops its round coordinate on exit, but the copy in the value survives.

Each time coordinate is a nonnegative Corgi integer, from zero through `9223372036854775807`.
In DDP, `delay` and `join_function` write the same tuple that `lift` reads.
At width zero, `lift` produces `(k, (v, ()))` and `delay((_, _) -> ())` leaves the time unchanged.
At width one, `lift` produces `(k, (v, (t)))` and `delay((_, _) -> (5))` advances a row to at least time five.
The parentheses in `(5)` construct a one-field tuple.
To add one to the current time, write `lift | delay((_, (_, (t))) -> ((t, 1) add))`.
If `t` already holds the whole tuple, pass it through as in `lift | delay((_, (_, t)) -> t)`.
Inside one loop at root width one, `delay((_, d) -> (0, d))` advances just the loop coordinate.

The server command `feed p 0 42 time=5` still takes a scalar for a one-coordinate time.

## Iteration

`set x = expr;` feeds each update of `expr` at `(.., n)` back into `x` at `(.., n + 1)`.
An update at the maximum of the last coordinate has no successor.
The variable `x` starts empty at `(.., 0)` and at `(.., n + 1)` holds what `expr` held at `(.., n)`.
Use the last coordinate of the scope containing the `set`, even when a child reads `x`.

- Inside a loop it is the innermost round.
  Leaving the loop drops that coordinate, so `name::x` gives the fixed point once all updates finish.
- Outside loops it is the last root coordinate.
  Each step is visible ([`upsert`](examples/recipes/upsert.ddp)) and feedback requires a positive root width.
- A region uses its parent's coordinates.

A loop can contain negation, reductions and further scopes.
A recursion that never stops changing holds up every program on the server.

Prioritized iteration uses `delay` to hold some rows back to later rounds, so that work likely to be undone waits ([`connected_components`](examples/recipes/connected_components.ddp)).
It can make the first computation much faster, and some later edits slower.

If a cycle relies on opposite updates cancelling, put an index on the cycle.
For example, `set s = x + s | arrange;` waits for each time to close and feeds back the net change to each row.
Without the `arrange`, even an insertion and a retraction at the same time can circulate indefinitely.
The worker can also run ahead of the input frontier and accumulate updates for future times.

A cycle that already reads an index can use it.
In the upsert recipe, `set before = table;` reads the index that `output table` publishes.
A cycle whose updates die out can run without an index.

Consider `set s = x + s | arrange;` with a single insertion in `x` at `(0, 0)`.
At `(0, 5)` the inserted row has multiplicity five in `s`.
Sealing the input to `[[1,0],[0,6]]` lets `spin` finish after those first steps.
Sealing to `[1,0]` alone asks `spin` to finish every step at first coordinate zero, while this recurrence keeps producing updates.

A `set` breaks a dependency cycle in the scope that owns the variable.
For example, the parent can read a region's output to update a variable that the region reads.

```
feed 0 as x : (int, ());
let r = region { let next = ::x + ::s | arrange; };
set s = r::next;
output previous = s;
```

Moving `set s` inside `r` while computing its next value in the parent from `r::s` would create a cycle between the parent binding and the region.
Keep the feedback in the parent or move the computation of the next value into the region too.

## Design positions

These are deliberate, and differ from what SQL users expect.

- **Inputs are multisets.** Feeding a row twice gives it a count of 2, and retracting an absent row gives it a count of -1. `distinct` keeps any row whose count is not zero. Replacing a key's value is a program's job ([`upsert`](examples/recipes/upsert.ddp)).
- **Arithmetic does not fail.** Integers wrap: `(9223372036854775807, 1) add` is `-9223372036854775808`. `(x, 0) div` is 0 and `(x, 0) rem` is `x`; division rounds toward zero, so `(-7, 2) div` is -3. A program that needs errors checks its operands and builds a `Result`.
- **There is no NULL.** A missing value is a variant. Declare an enum for it ([`left_join`](examples/recipes/left_join.ddp)); `() inject None` is refused, because `Option`'s `Some` lane has no shape until a value supplies one.
- **Nothing is durable.** A server's programs and data last as long as its process.
- **One server is one trust domain.** Programs share one command queue and one set of workers: a slow program delays the others, and a program that never finishes or crashes a worker stops them all.
- **Inputs belong to their program.** Another program cannot read an input, only an output. Changing a program's schema is a migration; a stable program that only publishes its inputs, read by programs whose inputs are bound to them, keeps views replaceable.
- **There are no dates or times of day.** Use integers, such as days or seconds since an epoch.
- **Joins match keys exactly.** A range or approximate join is a re-keying into buckets first.
- **Strings are byte lists.** A feed and a peek spell `"ann"` as `list(97,110,110)`.

## Seeing what a program does

`ddir-plan file.ddp` prints a program's plan and its inferred shapes without running it, and exits non-zero when a program has a problem.
`peek` reads an output at a time, `tail` follows its changes, and `inspect("tag")` prints a collection's updates to the server's stdout.
Only outputs can be read, so to see an intermediate collection, publish it as an output.
