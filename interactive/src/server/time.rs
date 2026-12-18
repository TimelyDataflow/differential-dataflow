//! Scalar client times and the timestamp used by host dataflows.

use super::*;
use crate::runtime::frame::MAX_LANES;

/// A point on a scalar input or output.
pub type OuterTime = u64;

/// The time programs and published traces run at: the first `k` coordinates are the root,
/// followed by one per loop. Scalar inputs use `k = 1`. Trailing zeros are trimmed.
pub type HostTime = crate::ir::Time;

/// Epoch `e` as a program time, with trailing zeros trimmed.
pub fn host_time(e: OuterTime) -> HostTime {
    HostTime::new(smallvec::smallvec![e])
}

/// Parse the root time width accepted by the server and the standalone planner.
pub fn parse_width(text: &str) -> Result<usize, String> {
    text.parse().ok().filter(|n| (1..=MAX_LANES as usize).contains(n))
        .ok_or_else(|| format!("width must be in 1..={MAX_LANES}"))
}

/// A scalar denotes the first coordinate. A vector names a point in product time.
pub fn parse_point(text: &str) -> Result<HostTime, String> {
    if let Ok(t) = text.parse() { return Ok(host_time(t)); }
    let coords: Vec<u64> = serde_json::from_str(text).map_err(|_| format!("invalid point {text:?}"))?;
    if !(1..=MAX_LANES).contains(&(coords.len() as u64)) { return Err(format!("a point needs 1 to {MAX_LANES} coordinates")); }
    Ok(HostTime::new(coords.into()))
}

/// Build a dataflow rooted directly at [`HostTime`], which refines `()`.
pub fn host_dataflow<R>(
    worker: &mut Worker,
    build: impl FnOnce(timely::dataflow::Scope<'_, HostTime>) -> R,
) -> R {
    worker.dataflow::<HostTime, _, _>(build)
}
