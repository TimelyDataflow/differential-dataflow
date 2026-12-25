# A DDIR optimizer written in DDIR

The example lowers a program, runs [four rules](optimize.ddp) on its scopes, and prints the original and rewritten plans. Ordinary installs continue to use the Rust passes. From the repository root, run

```sh
cargo run --release -p interactive --example optimizer -- interactive/optimizer/chain.ddp
cargo test -p interactive --example optimizer
cargo test --release -p interactive --example optimizer -- --include-ignored --nocapture
```

In [chain.ddp](chain.ddp), one arm arranges the input twice. Removing the second arrange reveals that the two maps have identical inputs. Sharing the maps makes the two indexes above them identical too. The final sum still needs **both** edges to its one shared input. An update of weight two must produce weight four.

## Where planning happens

1. **Parse and desugar.** The [pipe parser](../src/parse/pipe.rs) already makes some planning choices. In particular, [Fragment expansion](../src/parse/pipe/fragment.rs) follows the written order and emits binary operations. A planner choosing a different variable or atom order would want the Fragment before expansion.
2. **Lower to explicit operators.** [Lowering](../src/lower.rs) resolves names and scope boundaries, checks function calls at the requested time width, binds imports and finishes reducers and required arrangements. A [Program](../src/scope_ir.rs) records operators, ordered inputs, scopes, feedback and exports. A join reads an index. An explicit arrange can reuse one.
3. **Transform the program.** This example runs here. In the ordinary [server](../src/server/install.rs), installation checks the submitted program, runs [preparation](../src/passes/mod.rs) on a copy and checks it again. Provider shapes and the read floor are inputs to preparation. Even with the optional passes off, preparation interns duplicate imports.
4. **Render the prepared program.** [The backend](../src/backend/mod.rs) walks the scope tree to build the dataflow. It still chooses how to implement an operator, share row views of an index and arrange published outputs. The tree describes the relational operators and their wiring. It does not specify every allocation or kernel.

This distinction matters for testing. Feeding pretty-printed DDP through the front end again would test another lowering. The signed-update test instead installs both trees directly with the optional passes off.

## What crosses the boundary

[The example](main.rs) runs one DDIR evaluation per nonempty operator scope. Rust retains the actual operators. Each term gives a local id, an operator and its input ids in port order. Rust interns operator payloads by equality with input references removed. This preserves compiled lambda equality, half-join strictness and reduce limits. An inspect has its own identity because it prints. Negative ids identify external references, including individual child exports.

| Function | Decision | Reason it is safe |
| --- | --- | --- |
| `reuse_index` | Redirect an arrange to an earlier index | An arrange, reduce or bound trace already supplies the index. |
| `share_equal` | Choose the earliest equivalent local definition | Operator payloads and all corresponding input definitions agree. The earliest definition is in scope for every reader. |
| `live` | Keep representatives reachable from roots | Exports, feedback bindings, child imports and inspect effects are roots. Client inputs and scope boundaries stay in place. |
| `fuse_linear` | Combine a Linear with its sole Linear consumer | Count readers on live representatives, including each output, binding, child import and repeated input port. |

The DDIR outputs give each definition a representative, the set to retain and the links to fuse. Rust assembles the selected chains in dependency order, appending the original steps at each link. A shared prefix stays available to all readers. This packs a sequence of steps into one dataflow operator. Scalar composition is a separate rewrite. Rust applies those edits, renumbers references and checks export shapes. The example operates on valid, fully shaped input. It keeps child scopes intact and treats feedback as a boundary, so the graph within a scope is acyclic.

## Extending the example

For a new scope rewrite, try to state the corresponding rule as a named DDIR function. Describe its preconditions, give a case where it fires and one where the tempting rewrite is wrong, and compare results over changes including retractions. Keep rule-specific decisions in DDIR. When a rule cannot be expressed, record the missing information or operation alongside the Rust pass. This is a proposed review practice.

Some useful tests of this boundary remain open.

- Composing adjacent maps within a chain needs an operation on scalar graphs.
- Hoisting and sharing across scopes need parent links, indexed imports and information about time and effects.
- Projection and scalar simplification need shapes and facts about the expression graph. An opaque equality token cannot say which fields a function reads.
- Dropping impossible strict half-join work at the read floor needs the installation context.

The [tests](tests.rs) include a release sweep over example, plan-pair and benchmark programs. It checks that export shapes survive and a second application leaves the plan unchanged under the plan comparator. It also reports differences from the Rust default. Different valid plans are expected. The sweep is a structural check. Signed outputs and recursive execution are tested separately on small cases.
