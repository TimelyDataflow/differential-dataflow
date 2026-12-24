//! The corgi rendering substrate's internals: the columnar container on dataflow
//! edges ([`container`]) and its wire format (`bytes`), the columnar chunk and
//! its arrangement plumbing ([`chunk`]), a chunk's rows as compressed pages ([`pages`]), the key-hash shuffle ([`exchange`]),
//! and the join/half-join/reduce tactic bindings (`join`, `half_join`, `reduce`). The slots'
//! typing and compiling are the expression language's, in `crate::lambda`. The `Backend` impl wiring these into rendering is
//! `crate::backend::corgi`.

pub(crate) mod bytes;
pub mod chunk;
pub mod container;
pub mod diffs;
pub mod exchange;
pub mod feed;
pub mod frame;
pub mod pages;
pub(crate) mod half_join;
pub(crate) mod join;
pub(crate) mod reduce;
mod search;
pub mod times;
#[cfg(test)]
pub(crate) mod fixtures;

// Internal traffic uses the same limits as local publication. External feeds
// impose their own byte and row budgets in frame.
const LOCAL: corgi::Limits = corgi::Limits { input_bytes: usize::MAX, nodes: usize::MAX,
    rows: usize::MAX, loaded_bytes: usize::MAX, depth: 128 };

static EMPTY: std::sync::LazyLock<corgi::Root> =
    std::sync::LazyLock::new(|| corgi::build(|h| h.unit(0)).unwrap());
