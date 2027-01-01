# DDIR decision log

The [language reference](LANGUAGE.md) describes how to write a program.
The [architecture notes](README.md#architecture) describe the implementation.
This log records the choices we want to preserve and the reasons to revisit them.

## 2026-12-31 · Separate lowering, transforms and rendering

An explicit program says which operators run, how they share results and where data cross scope boundaries.
Many explicit programs can compute the same answers.

- **Lowering** expands shorthand and supplies what rendering requires.
  If a join reads rows where it needs an index, lowering inserts an `arrange`.
  Two references to one definition read the same result.
  Lowering preserves distinct definitions even when their computations are identical.
- **A transform** proposes another explicit program.
  An optimization should explain its assumptions, what it saves and what it might cost.
  The author can choose the default passes, select particular passes or decline them all.
- **Rendering** implements the chosen graph.
  Several linear steps can run in one timely operator.
  The graph already says which indexes to build and which readers share them.

A valid program is explicit when lowering has nothing left to expand or supply.
Lowering an explicit program at the same time width with the same declarations should preserve the graph.
This concerns operators, edges, sharing and scope crossings.
Renaming a local binding or reordering independent statements can change slot numbers, construction order and the identifiers seen in diagnostics.
For example, [lowering](src/lower.rs) collects a child scope's free names in sorted order.

To [test the printer](src/plan/compare.rs), print a chosen graph, lower the text in the same context and compare the graphs up to renumbering and the grouping of linear steps.
Running the optimizer again could conceal an extra index or discover a new rewrite.
Optimizer idempotence is a separate property that we do not require.
Authors can choose meaningful names and pipeline breaks without adopting the printer's formatting.

See [#1221](https://github.com/TimelyDataflow/differential-dataflow/pull/1221), [#1223](https://github.com/TimelyDataflow/differential-dataflow/pull/1223) and [#1227](https://github.com/TimelyDataflow/differential-dataflow/pull/1227).

## 2026-12-31 · Declare which inputs have indexes

A program declares a private writable port with `feed` and reads a published arrangement with `input`.
Only the arrangement supplies retained history to a new subscriber.
Function parameters take the representation of the caller's argument.

Previously a binding supplied at load time could change where the program built indexes.
Now the [declarations](LANGUAGE.md#inputs) suffice to lower the program before the bindings are known.
Two labels remain distinct even if the caller binds both to one trace.
The structural pass may then merge the imports.

See [#1224](https://github.com/TimelyDataflow/differential-dataflow/pull/1224) and [#1229](https://github.com/TimelyDataflow/differential-dataflow/pull/1229).

## 2026-12-31 · Each arrange in the chosen graph builds an index

A program output binds and publishes an index.
If its expression supplies rows, lowering adds an `arrange` and binds the name to that result.
Local readers of the name use the published index.

```ddp
input rows : (int, int);
let working = rows | min;
output shared = working;
output separate = working | arrange;
```

With passes off, `shared` publishes the index built by `min`.
A reader retaining old versions of `shared` can hold back compaction of the index that `min` consults on every change.
A reader of `separate` holds history on a different trace.
The extra index costs memory and work to maintain.

When the [same declaration](https://github.com/TimelyDataflow/differential-dataflow/pull/1144) could supply rows or an index, it helped to let the renderer reuse an available index.
With declared input modes, lowering can see which inputs already have an index.
An optimizer can still remove the extra `arrange` to save work.
An author who wants independent compaction can inspect that choice and decline it.

See [#1225](https://github.com/TimelyDataflow/differential-dataflow/pull/1225) and [#1226](https://github.com/TimelyDataflow/differential-dataflow/pull/1226).

## 2026-12-31 · Preserve progress through feedback

Feedback advances time and supplies rows, at the root and inside loops.
Some cycles converge because their updates die out.
Others rely on an index to cancel opposite updates before feeding back the net change.
Put the index on the cycle in the latter case.

An optimization must preserve termination when the original computation terminates.
For example, two inverse maps may have an arrangement between them.
Bypassing all three can leave the same visible rows while an insertion and its retraction circulate forever.
A [regression test](tests/root_var.rs) checks that the output frontier empties after the input closes.

See [#1228](https://github.com/TimelyDataflow/differential-dataflow/pull/1228).

## 2026-12-31 · Keep preparation assumptions with the plan

[Preparation](src/server/install.rs) checks the submitted graph and applies the selected passes.
A rewrite may rely on an import's row shape or specialize a strict half join to a particular read floor.
The prepared plan records these assumptions without holding the traces open.

Installation checks the chosen graph against the current catalog before building operators.
For example, the producer may have been replaced or its trace compacted beyond the chosen floor.
The caller can prepare again if an assumption fails.
Installation never silently reoptimizes a plan the caller has already inspected.

See [#1229](https://github.com/TimelyDataflow/differential-dataflow/pull/1229).

## 2026-12-31 · Make scope crossings visible

**Design goal for explicit DDP.**
The [source language](LANGUAGE.md#sources) still accepts bare references to enclosing bindings.

Use a bare name for a local binding.
For a cross-scope reference, start the path at the least common ancestor of the reader and the definition.
Omit the anchor when the reader is that ancestor.
Otherwise use `::` for the root or the name of the enclosing scope.
A reader can locate the definition without searching successive enclosing scopes.

Within `u`, read a descendant as `q::s::a`.
At the root, read it as `u::q::s::a`.
Both paths use one export from `q` into `u`.
Only the second crosses the boundary of `u`.
If `u` is a loop, that crossing drops the round coordinate.

## 2026-12-27 · Declare the interface at the root

Declare each input once, with its shape, at the root of a program or function.
Declare outputs there too.
A reader can find the interface without searching expressions and nested scopes.
An [input alias](LANGUAGE.md#inputs) lets the author change a local name without changing what a client supplies.
It also lets a program read and publish the same external name.

Use the same identifier rules for labels and bindings, with numbered input labels as a separate case.
Quotes mark text such as an `inspect` tag.
Programs and clients compare identifiers in the same [Unicode normalization form](src/names.rs), NFC.
Normalizing rows or strings would change the data.

See [#1206](https://github.com/TimelyDataflow/differential-dataflow/pull/1206), [#1207](https://github.com/TimelyDataflow/differential-dataflow/pull/1207), [#1208](https://github.com/TimelyDataflow/differential-dataflow/pull/1208) and [#1210](https://github.com/TimelyDataflow/differential-dataflow/pull/1210).
