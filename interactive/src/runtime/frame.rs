//! The payload of a binary `data` frame: a batch of updates as columns, for a client to decode.
//!
//! ```text
//! u64 rows | u64 lanes | u64 key_bytes | u64 val_bytes | keys | vals | i64 * rows diffs | u64 * rows * lanes times
//! ```
//!
//! Every quantity is little-endian. `keys` and `vals` are each one column in corgi's
//! self-describing encoding (`CORGIAR2`), so a decoder reads their shapes from the bytes.
//! The times are `lanes` columns of `rows` words, one per coordinate. A timestamped feed
//! supplies one point per row. Tails use the declared width, at least one lane.
//! Snapshots and time=now use zero.
//! Every section is a whole number of 64-bit words.

use corgi::{Limits, Shape, ValidatedValue};

use crate::runtime::container::Updates;
use crate::ir::Diff;

/// Bound the number of time lanes even for an empty frame, where lanes occupy no payload bytes.
pub const MAX_LANES: u64 = 64;

/// `updates`, each at its time in `lanes` (one column per time coordinate; none for no times), as
/// a frame's payload.
pub fn encode(updates: &Updates, lanes: &[Vec<u64>]) -> Vec<u8> {
    encode_at_width(updates, lanes, lanes.len())
}

/// Write the declared number of time coordinates, padding omitted trailing lanes directly in the frame.
pub fn encode_at_width(updates: &Updates, lanes: &[Vec<u64>], width: usize) -> Vec<u8> {
    let rows = updates.len();
    assert!(lanes.len() <= width, "time exceeds frame width");
    assert!(width as u64 <= MAX_LANES, "a frame holds at most {MAX_LANES} time lanes");
    assert!(lanes.iter().all(|lane| lane.len() == rows), "every time lane has a time per update");
    assert_eq!((updates.keys.len(), updates.vals.len()), (rows, rows));
    let keys = updates.keys.encoded().expect("serializable keys");
    let vals = updates.vals.encoded().expect("serializable values");
    let len = 32 + keys.len() + vals.len() + 8 * rows * (1 + width);
    let mut bytes = Vec::with_capacity(len);
    for count in [rows, width, keys.len(), vals.len()] {
        bytes.extend_from_slice(&(count as u64).to_le_bytes());
    }
    bytes.extend_from_slice(&keys);
    bytes.extend_from_slice(&vals);
    corgi::with_ints!(updates.diffs.reader(), |read| {
        for i in 0..rows { bytes.extend_from_slice(&read(i).to_le_bytes()); }
    });
    for time in lanes.iter().flatten() {
        bytes.extend_from_slice(&time.to_le_bytes());
    }
    bytes.resize(len, 0);
    bytes
}

/// A frame's updates, and their time lanes.
pub fn decode(bytes: &[u8]) -> Result<(Updates, Vec<Vec<u64>>), String> {
    bounded(bytes, u64::MAX)
}

fn bounded(bytes: &[u8], max_rows: u64) -> Result<(Updates, Vec<Vec<u64>>), String> {
    let word = |at: usize| -> Result<u64, String> {
        bytes.get(at..at + 8).map(|w| u64::from_le_bytes(w.try_into().unwrap())).ok_or_else(|| format!("frame: no word at byte {at}"))
    };
    let (rows, lanes) = (word(0)?, word(8)?);
    if lanes > MAX_LANES {
        return Err(format!("frame: {lanes} time lanes, more than the {MAX_LANES} a frame holds"));
    }
    let (ks, vs) = (word(16)?, word(24)?);
    let end = 32u64.checked_add(ks).and_then(|n| n.checked_add(vs));
    let tail = rows.checked_mul(8 * (1 + lanes));
    if end.zip(tail).and_then(|(a,b)| a.checked_add(b)) != Some(bytes.len() as u64) {
        return Err("frame: invalid section lengths".into());
    }
    let mut at = end.unwrap() as usize;
    // Budget node metadata and explicit controls relative to the wire size.
    // Also bound virtual rows independently of the size of a formula.
    let limits = Limits { input_bytes: bytes.len(), nodes: bytes.len()/16,
        loaded_bytes: bytes.len().saturating_mul(16), depth: 128,
        rows: usize::try_from(max_rows).unwrap_or(usize::MAX).saturating_mul(16) };
    let mid = 32 + ks as usize;
    let keys = std::sync::Arc::new(ValidatedValue::from_bytes(&bytes[32..mid], limits)?);
    let vals = std::sync::Arc::new(ValidatedValue::from_bytes(&bytes[mid..at], limits)?);
    if keys.len() as u64 != rows || vals.len() as u64 != rows {
        return Err("frame: inconsistent row counts".into());
    }
    let named = keys.max_node_rows().max(vals.max_node_rows()) as u64;
    if named > max_rows {
        return Err(format!("frame: a column names {named} rows, more than the {max_rows} a feed may"));
    }
    let (rows, lanes) = (rows as usize, lanes as usize);
    let mut column = || -> Result<Vec<u64>, String> {
        let words = (0..rows).map(|i| word(at + 8 * i)).collect();
        at += 8 * rows;
        words
    };
    let diffs: Vec<Diff> = column()?.into_iter().map(|w| w as Diff).collect();
    let times = (0..lanes).map(|_| column()).collect::<Result<Vec<_>, _>>()?;
    crate::coordinate::check_lanes(&times)?;
    Ok((Updates { keys, vals, diffs: diffs.into() }, times))
}

/// The updates of a frame fed to an input whose declared shapes are `key` and `val`, whose keys
/// and values have exactly those shapes, whatever their storage, and the time of each if the frame
/// has a time lane, as a `tail`'s frames have: a frame with no time lane is a feed whose rows take
/// the time it is fed at. A column can name more rows than its bytes hold (a `Unit` says how many
/// it has), so a frame naming more than `max_rows` rows anywhere is refused before any work is
/// done per row.
pub fn decode_feed(bytes: &[u8], (key, val): &(Shape, Shape), max_rows: u64) -> Result<(Updates, Vec<Vec<u64>>), String> {
    let (updates, lanes) = bounded(bytes, max_rows)?;
    let shapes = (updates.keys.root().shape(), updates.vals.root().shape());
    if shapes.0 != *key || shapes.1 != *val {
        return Err(format!("frame: rows of shape ({}, {}), but the input's are ({key}, {val})", shapes.0, shapes.1));
    }
    Ok((updates, lanes))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::feed::FeedDecoder;

    /// A frame decodes to the updates and times it was made from.
    #[test]
    fn frames_round_trip() {
        let key = Shape::Prod(vec![Shape::Int, Shape::List(Box::new(Shape::Int))]);
        let val = Shape::Sum(vec![Shape::Float, Shape::Unit]);
        let mut decoder = FeedDecoder::new(&key, &val);
        decoder.push("tuple(1,list(104,105))", Some("inject(0,2.5)"), 3).unwrap();
        decoder.push("tuple(-7,list())", Some("inject(1,tuple())"), -1).unwrap();
        let updates = decoder.finish();
        assert_eq!(decode(&encode(&updates, &[])).unwrap(), (updates.clone(), vec![]));
        let lanes = vec![vec![4, i64::MAX as u64]];
        assert!(decode(&encode(&updates, &[vec![4, 1 << 63]])).is_err());
        assert_eq!(decode(&encode(&updates, &lanes)).unwrap(), (updates.clone(), lanes));
        let mut short = encode(&updates, &[]);
        let mut odd = vec![0];
        odd.extend_from_slice(&short);
        assert_eq!(decode(&odd[1..]).unwrap().0, updates);
        for at in [16, 24] {
            let mut bad = short.clone();
            bad[at..at+8].copy_from_slice(&u64::MAX.to_le_bytes());
            assert!(decode(&bad).is_err());
        }
        short.pop();
        assert!(decode(&short).is_err(), "a frame cut short");
    }

    /// A feed frame is read only at its input's shapes, with its times if it has them, and naming
    /// no more rows than a feed may.
    #[test]
    fn feed_frames_are_checked() {
        let shape = (Shape::Prod(vec![Shape::Int, Shape::List(Box::new(Shape::Int))]), Shape::Unit);
        let mut decoder = FeedDecoder::new(&shape.0, &shape.1);
        decoder.push("tuple(1,list(104,105))", None, 3).unwrap();
        decoder.push("tuple(-7,list())", None, -1).unwrap();
        let updates = decoder.finish();
        assert_eq!(decode_feed(&encode(&updates, &[]), &shape, 1 << 20).unwrap(), (updates.clone(), vec![]));
        assert_eq!(decode_feed(&encode(&updates, &[vec![4, 9]]), &shape, 1 << 20).unwrap(), (updates.clone(), vec![vec![4, 9]]), "a frame with times");
        assert!(decode_feed(&encode(&updates, &[]), &(Shape::Int, Shape::Unit), 1 << 20).is_err(), "another shape");
        let units = Updates { keys: corgi::build(|h| h.unit(5)).unwrap(), vals: corgi::build(|h| h.unit(5)).unwrap(), diffs: vec![1; 5].into() };
        let unit = (Shape::Unit, Shape::Unit);
        assert!(decode_feed(&encode(&units, &[]), &unit, 5).is_ok());
        assert!(decode_feed(&encode(&units, &[]), &unit, 4).is_err(), "more rows than a feed may");
    }

    /// Counts that do not fit the frame are refused, not overflowed or allocated.
    #[test]
    fn impossible_counts_are_errors() {
        let empty = Updates::empty(&(Shape::Int, Shape::Unit));
        let with = |rows: u64, lanes: u64| {
            let mut bytes = encode(&empty, &[]);
            bytes[..8].copy_from_slice(&rows.to_le_bytes());
            bytes[8..16].copy_from_slice(&lanes.to_le_bytes());
            decode(&bytes)
        };
        assert!(with(0, 0).is_ok());
        assert!(with(0, u64::MAX).is_err(), "lanes past the most a frame holds");
        assert!(with(0, MAX_LANES + 1).is_err());
        assert!(with(u64::MAX, 1).is_err(), "a row count whose bytes overflow");
        assert!(with(u64::MAX / 8, 0).is_err());
    }
}
