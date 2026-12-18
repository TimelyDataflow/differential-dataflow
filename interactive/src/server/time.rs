//! Scalar client times and the timestamp used by host dataflows.

use super::*;
use crate::runtime::frame::MAX_LANES;

/// The time programs and published traces run at: the first `k` coordinates are the root,
/// followed by one per loop. Scalar inputs use `k = 1`. Trailing zeros are trimmed.
pub type HostTime = crate::ir::Time;

impl From<Coord> for HostTime {
    fn from(epoch: Coord) -> Self { Self::new(smallvec::smallvec![epoch]) }
}

/// Epoch `e` as a program time, with trailing zeros trimmed.
/// Panics if the epoch exceeds the maximum coordinate.
/// Use [`host_point`] for untrusted input or `HostTime::from(coord)` for a checked [`Coord`].
pub fn host_time(e: u64) -> HostTime {
    Coord::try_from(e).expect("invalid epoch").into()
}

/// A product time with each coordinate checked against the Corgi integer range.
pub fn host_point(coords: impl IntoIterator<Item = u64>) -> Result<HostTime, String> {
    coords.into_iter().map(Coord::try_from).collect::<Result<_, _>>().map(HostTime::new)
}

/// Parse the root time width accepted by the server and the standalone planner.
pub fn parse_width(text: &str) -> Result<usize, String> {
    text.parse().ok().filter(|n| (0..=MAX_LANES as usize).contains(n))
        .ok_or_else(|| format!("width must be in 0..={MAX_LANES}"))
}

/// A scalar denotes the first coordinate. A vector names a point in product time.
/// `()` is the empty tuple. The command language reserves `[]` for the empty frontier.
pub fn parse_point(text: &str) -> Result<HostTime, String> {
    if text == "()" { return Ok(HostTime::default()); }
    if let Ok(t) = text.parse() { return host_point([t]); }
    // Bracketed coordinates retain the JSON integer syntax of frontier points.
    const SPACE: [char; 4] = [' ', '\t', '\r', '\n'];
    let invalid = || format!("invalid point {text:?}");
    let bad_width = || format!("a point needs 1 to {MAX_LANES} coordinates");
    let inner = text.trim_matches(SPACE).strip_prefix('[').and_then(|s| s.strip_suffix(']')).ok_or_else(invalid)?;
    if inner.trim_matches(SPACE).is_empty() { return Err(bad_width()); }
    let mut coords = smallvec::SmallVec::new();
    for field in inner.split(',') {
        if coords.len() == MAX_LANES as usize { return Err(bad_width()); }
        let field = field.trim_matches(SPACE);
        if field.starts_with('+') || (field.len() > 1 && field.starts_with('0')) { return Err(invalid()); }
        coords.push(Coord::try_from(field.parse::<u64>().map_err(|_| invalid())?)?);
    }
    Ok(HostTime::new(coords))
}

/// Build a dataflow rooted directly at [`HostTime`], which refines `()`.
pub fn host_dataflow<R>(
    worker: &mut Worker,
    build: impl FnOnce(timely::dataflow::Scope<'_, HostTime>) -> R,
) -> R {
    worker.dataflow::<HostTime, _, _>(build)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scalar_and_product_points() {
        assert_eq!(parse_point("5").unwrap(), parse_point("[5,0]").unwrap());
        assert_eq!(&parse_point(" [0, 9223372036854775807] ").unwrap()[..], &[Coord::ZERO, Coord::MAX]);
        for text in ["9223372036854775808", "[0,9223372036854775808]", "[]", "[1,]", "[,1]", "1,2", "[[1]]", "[-1]", "[+1]", "[01]", "[1.0]", "[18446744073709551616]"] {
            assert!(parse_point(text).is_err(), "{text}");
        }
        // Count coordinates before trimming trailing zeros.
        let zeros = vec!["0"; MAX_LANES as usize].join(",");
        assert_eq!(parse_point(&format!("[{zeros}]")).unwrap(), host_time(0));
        assert!(parse_point(&format!("[{zeros},0]")).is_err());
    }
}
