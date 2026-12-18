//! A time coordinate fits in a Corgi integer and starts at zero.
//! Zero is also the identity for path summaries and the padding for absent lanes.

use std::fmt;
use differential_dataflow::lattice::Lattice;
use timely::PartialOrder;
use timely::progress::{PathSummary, Timestamp};

/// An integer in 0..=i64::MAX.
#[derive(Clone, Copy, Default, Eq, PartialEq, Ord, PartialOrd, Hash, serde::Serialize, serde::Deserialize)]
#[serde(try_from = "u64", into = "u64")]
pub struct Coord(i64);

impl Coord {
    pub const ZERO: Self = Self(0);
    pub const ONE: Self = Self(1);
    pub const MAX: Self = Self(i64::MAX);

    /// Subtract one, saturating at the minimum.
    pub(crate) fn predecessor(self) -> Self { Self((self.0 - 1).max(0)) }
}

/// Validate raw time columns before any rows are admitted or their frontier is computed.
pub(crate) fn check_lanes(lanes: &[Vec<u64>]) -> Result<(), String> {
    for &x in lanes.iter().flatten() { Coord::try_from(x)?; }
    Ok(())
}

impl TryFrom<u64> for Coord {
    type Error = String;
    fn try_from(value: u64) -> Result<Self, String> {
        i64::try_from(value).map(Self).map_err(|_| format!("time coordinate {value} exceeds {}", Self::MAX))
    }
}

impl From<Coord> for u64 {
    fn from(value: Coord) -> Self { value.0 as u64 }
}

impl From<Coord> for i64 {
    fn from(value: Coord) -> Self { value.0 }
}

impl fmt::Debug for Coord {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { fmt::Debug::fmt(&self.0, f) }
}

impl fmt::Display for Coord {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { fmt::Display::fmt(&self.0, f) }
}

impl PartialOrder for Coord {
    fn less_equal(&self, other: &Self) -> bool { self <= other }
}

impl Lattice for Coord {
    fn join(&self, other: &Self) -> Self { *self.max(other) }
    fn meet(&self, other: &Self) -> Self { *self.min(other) }
}

impl Timestamp for Coord {
    type Summary = Self;
    fn minimum() -> Self { Self::ZERO }
}

impl PathSummary<Coord> for Coord {
    fn results_in(&self, src: &Coord) -> Option<Coord> { src.0.checked_add(self.0).map(Coord) }
    fn followed_by(&self, other: &Self) -> Option<Self> { self.results_in(other) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn summaries_stop_at_the_last_coordinate() {
        let last = Coord::MAX;
        let before = last.predecessor();
        assert_eq!(Coord::minimum().predecessor(), Coord::ZERO);
        assert_eq!(Coord::ONE.results_in(&before), Some(last));
        assert_eq!(before.followed_by(&Coord::ONE), Some(last));
        assert_eq!(Coord::ONE.results_in(&last), None);
        assert_eq!(last.followed_by(&Coord::ONE), None);
    }
}
