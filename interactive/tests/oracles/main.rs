//! The suites that CI also runs in release, as one test binary.
//!
//! A release binary optimizes all of DDIR again, whichever suite it holds, so the suites share one.
//! Pick a suite by its module:
//! `cargo test --release -p interactive --test oracles -- explain:: --include-ignored`

mod bitemporal;
mod difftest;
mod explain;
mod tritemporal;
