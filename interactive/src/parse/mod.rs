//! Concrete syntax for DD IR programs.
//!
//! One front-end: `pipe::parse()` — pipe-oriented syntax (`expr | op | op`)
//! for `.ddp` files.
//!
//! This module is syntax only. The *collection* language (`Expr`/`Stmt`)
//! defined here describes the dataflow graph; its slots are corgi lambdas
//! ([`Lambda`]).

pub mod pipe;

use crate::ir::Lambda;

/// Surface reduction names. Lowering expands these into reduction expressions.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub enum Reducer {
    Min,
    /// Records with nonzero accumulated diffs, regardless of sign.
    Distinct,
    /// Each row with the sum of its diffs, emitted only when nonzero.
    Count,
    /// Ordered values, each repeated by its positive diff.
    Collect,
    /// A lambda over each key and its values, handed only the first `limit` of them when given.
    Expr(Lambda, Option<usize>),
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub enum Expr {
    /// An input, by its label: `input N` or `input "name"`. The label is the input's identity.
    Input(crate::scope_ir::InputId),
    /// Shape ascription on an input: `input N : shape`.
    TypedSource(Box<Expr>, corgi::Shape),
    Name(String),
    /// A scope path. The bool marks a leading `::`.
    Path(Vec<String>, bool),
    /// A path checked against the scope tree before lowering.
    ResolvedPath { anchor: Vec<String>, target: Vec<String>, field: String },
    Map(Box<Expr>, Lambda),
    Join(Box<Expr>, Box<Expr>, Lambda),
    /// `stream | half_join(arrangement, strict, projection)`: see `scope_ir::Node::HalfJoin`.
    HalfJoin(Box<Expr>, Box<Expr>, bool, Lambda),
    Reduce(Box<Expr>, Reducer),
    Filter(Box<Expr>, Lambda),
    Negate(Box<Expr>),
    /// Multiply each row's diff by its value, leaving its key as the row. See `LinearOp::Scale`.
    Scale(Box<Expr>),
    /// Replace each row with the lambda's list of complete rows.
    FlatMap(Box<Expr>, Lambda),
    /// Pair each row's value with its whole time. See `LinearOp::Lift`.
    Lift(Box<Expr>),
    /// Replace each row by a list of `(row, time, diff)`. See `LinearOp::JoinFunction`.
    JoinFunction(Box<Expr>, Lambda),
    Inspect(Box<Expr>, String),
    Concat(Vec<Expr>),
    Arrange(Box<Expr>),
}

#[derive(Debug)]
pub enum Stmt {
    /// A closed collection program. Type parameter IDs are local to this definition.
    Func { name: String, params: Vec<String>, body: Vec<Stmt> },
    /// `input label as name : shape;`, where the name may be left out when it is the label.
    /// Only valid at the root of a program or function. Only the name is bound.
    Input(crate::scope_ir::InputId, String, crate::scope_ir::RowShape),
    /// A region whose visible bindings are the function's named outputs.
    Call { name: String, func: String, args: Vec<(String, Expr)> },
    /// `let name = expr;`, with an optional declared shape as for `var`.
    Let(String, Option<crate::scope_ir::RowShape>, Expr),
    /// Optional feedback declaration: `var name;` or `var name : shape;`.
    Var(String, Option<crate::scope_ir::RowShape>),
    /// Feedback binding: `set name = expr;`.
    Set(String, Expr),
    Scope(String, crate::scope_ir::ScopeKind, Vec<Stmt>),
    /// `output name = expr;` binds a local name like a let and exports that binding.
    PublicLet(String, Option<crate::scope_ir::RowShape>, Expr),
    /// `output "name" = expr;` — registers a named output in the program, with
    /// an optional declared shape as for `var`. Only valid at the root scope.
    Output(String, Option<crate::scope_ir::RowShape>, Expr),
}
