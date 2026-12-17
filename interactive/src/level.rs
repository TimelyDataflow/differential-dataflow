//! Coordinate positions, independent of PointStamp's trimmed storage.

use crate::scope_ir::ScopeKind;

#[derive(Clone, Copy, Debug)]
pub(crate) struct Level {
    pub(crate) root: usize,
    /// Number of enclosing loops, independent of lexical nesting.
    pub(crate) depth: usize,
}

impl Level {
    pub(crate) fn root(root: usize) -> Self { Self { root, depth: 0 } }
    pub(crate) fn width(self) -> usize { self.root + self.depth }
    pub(crate) fn enter(self, kind: ScopeKind) -> Self {
        Self { depth: self.depth + usize::from(kind == ScopeKind::Loop), ..self }
    }
    pub(crate) fn leave(self, kind: ScopeKind) -> Self {
        Self { depth: self.depth - usize::from(kind == ScopeKind::Loop), ..self }
    }
}
