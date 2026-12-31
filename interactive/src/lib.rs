//! DDIR: an interpreted intermediate representation for differential dataflow.
//!
//! The modules below are this crate's whole public surface, grouped by layer. Outside tests, a
//! module uses only its own layer and the ones above it. The comment on each module says what
//! escapes it, meaning what the server, the tests and the examples use. Everything else is
//! `pub(crate)` or private. `unreachable_pub` flags a `pub` item that cannot escape; it does not
//! flag one that escapes but that nothing outside uses, so check for those by hand.

#![warn(unreachable_pub)]

// `canonical`: the spelling names are kept in, which corgi's rule for names decides.
pub mod names;
// The IR's vocabulary, and the expression language its slots are written in.
// Time coordinates, exposed through the server.
mod coordinate;
// `Lambda`, `LinearOp`, `Reducer`, `Diff`.
pub mod ir;
// `Lambda`, and the registry of host functions: `Function`, `register`, `lookup`.
pub mod lambda;
// Crate-only: canonical reducer definitions and value projection composition.
mod reducers;
// `HostOperator` and its registry: collections that the embedding program computes.
pub mod operator;
// The scope tree: `Program`, `Scope`, `Item`, `Node`, `Ref`, `Source` and their parts. Plain data,
// so every field is public.
pub mod scope_ir;

// The language: text to a typed scope tree.
// `pipe::parse`, the `.ddp` parser, and the statements it returns (`Stmt`, `Expr`).
pub mod parse;
// `lower_tree`: parsed statements to a scope tree.
pub mod lower;
// `infer` and every collection's shape (`CollShape`, `ScopeShapes`, `Problems`).
pub mod shapes;
// `validate`: what must hold for a program to render, and the `Valid` program the renderer takes.
pub mod validate;

// Scope-tree rewriting: one module, with `passes::run` as the preparation entry point.
// `optimize` runs just the optimizer; `projection` also exposes the demand analysis.
pub mod passes;
// Explanation construction: `explain`, `explain_with`, `Options`, `clone_identity`.
pub mod explain;

// `report`: read-only planning stages, and their diagnostic printer.
pub mod plan;

// The runtime: rendering a scope tree onto differential dataflow.
// Only the statement labels escape (`LabelEvent`, `LabelEventBuilder`), for a logger to read;
// the `Backend` trait and `render_tree` are the crate's own.
pub mod backend;
// The columnar runtime. Its public data formats include `container`'s `Updates` and
// `CorgiContainer`, `chunk::CorgiChunk`, their time columns (`times::Times`),
// `feed::FeedDecoder`, `frame`'s encoders and decoders, and `exchange::GatherPact`.
// External host kernels implement `corgi::HostKernel` on whole columns in the caller's `corgi::Heap` and register with `lambda::register`.
pub mod runtime;

// The host: installing, feeding and reading programs.
// `register`: the server's own diagnostics as `diag.*` collections, kept in a `Diagnostics`.
pub mod diag;
// `Server`, `evaluate`, and the host's time and container types.
pub mod server;

mod level;
