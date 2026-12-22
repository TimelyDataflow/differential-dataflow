//! The wire format for a [`CorgiContainer`] — what a worker sends when a container crosses a
//! process boundary.
//!
//! Four columns and one framing header:
//!
//! ```text
//! u64 keys_len | u64 vals_len | u64 times_len | u64 diffs_len | keys | vals | times | diffs
//! ```
//!
//! All four go through the shared frame codec, which writes each leaf column as one contiguous
//! run of its stored bytes. A batch of a million `(u64, u64)` keys is two headers and two 8 MB
//! writes — no per-row framing, no per-row dispatch. A frame's length is known before writing
//! and the receiver can read the validated column directly.
//!
//! Each section occupies whole 64-bit words, so an aligned buffer keeps every
//! section aligned. Exchange copies the four columns in contiguous runs.
//! Encoding rows with bincode would walk each key and value in every update.
//!
//! All workers must use the same encoding. The client feed and snapshot
//! protocols still carry signed integers.

use super::diffs::Diffs;
use timely::bytes::arc::Bytes;
use timely::dataflow::channels::ContainerBytes;

use super::LOCAL;
use corgi::{Root, ValidatedValue};
use crate::runtime::times::Times;
use crate::runtime::container::CorgiContainer;

/// Read a `u64` length word out of the framing header.
fn header_word(header: &[u8], i: usize) -> usize {
    u64::from_le_bytes(header[i * 8..i * 8 + 8].try_into().unwrap()).try_into().expect("length fits usize")
}

impl ContainerBytes for CorgiContainer {
    fn from_bytes(mut bytes: Bytes) -> Self {
        assert!(bytes.len() >= 32);
        let header = bytes.extract_to(32);
        let (kl, vl, tl, dl) = (header_word(&header, 0), header_word(&header, 1), header_word(&header, 2), header_word(&header, 3));

        assert_eq!([kl, vl, tl, dl].into_iter().try_fold(0usize, usize::checked_add), Some(bytes.len()));
        let [keys, vals, times, diffs] = [(kl, "key"), (vl, "val"), (tl, "time"), (dl, "diff")].map(|(len, column)| {
            std::sync::Arc::new(ValidatedValue::from_bytes(&bytes.extract_to(len), LOCAL).unwrap_or_else(|e| panic!("corgi {column} column decode: {e:?}")))
        });

        // The four columns are one table, so they must agree on how many rows it has. Checking
        // that here is not ceremony — it is the only layer that knows the answer.
        //
        // validation guarantees a structurally sound root, but not a *small* one: the
        // payload-free constructors declare rows without spending bytes, so a `Unit` can name a
        // trillion rows in a short header and nothing inside corgi can call that wrong. Constant
        // times and diffs take no bytes either, so agreement does not bound the count.
        //
        // That is the sender's honesty, which is the boundary a cluster-internal exchange accepts;
        // a caller that wants a hard ceiling has `ValidatedValue::max_node_rows`.
        let rows = diffs.len();
        assert_eq!(times.len(), rows, "corgi container: {} times for {rows} diffs", times.len());
        assert_eq!(keys.len(), rows, "corgi container: {} keys for {rows} diffs", keys.len());
        assert_eq!(vals.len(), rows, "corgi container: {} vals for {rows} diffs", vals.len());
        CorgiContainer { keys, vals, times: Times::from_frame(times), diffs: Diffs::from_frame(diffs) }
    }

    fn length_in_bytes(&self) -> usize {
        32 + self.frames().map(|frame| frame.encoded().unwrap().len()).iter().sum::<usize>()
    }

    fn into_bytes<W: std::io::Write>(&self, writer: &mut W) {
        let frames = self.frames().map(|frame| frame.encoded().unwrap());
        for frame in &frames { writer.write_all(&(frame.len() as u64).to_le_bytes()).unwrap(); }
        for frame in &frames { writer.write_all(frame).unwrap(); }
    }
}

impl CorgiContainer {
    pub(super) fn frames(&self) -> [&Root; 4] { [&self.keys, &self.vals, self.times.frame(), self.diffs.frame()] }
}

#[cfg(test)]
mod test {
    use timely::dataflow::channels::ContainerBytes;

    use crate::runtime::container::CorgiContainer;
    use crate::ir::{Diff, Time};

    type Update = ((String, String), Time, Diff);

    /// Serialize through the same two-step timely uses (size, then write) and decode the result,
    /// checking that the promised size is the size delivered.
    fn round_trip(c: &CorgiContainer) -> CorgiContainer {
        let len = c.length_in_bytes();
        let mut buf: Vec<u8> = Vec::with_capacity(len);
        c.into_bytes(&mut buf);
        assert_eq!(buf.len(), len, "length_in_bytes disagrees with into_bytes");
        assert_eq!(buf.len() % 8, 0, "encoding is not word-aligned");
        let bytes = timely::bytes::arc::BytesMut::from(buf).freeze();
        <CorgiContainer as ContainerBytes>::from_bytes(bytes)
    }

    fn time(outer: u64, coords: &[u64]) -> Time {
        crate::server::host_point(std::iter::once(outer).chain(coords.iter().copied())).unwrap()
    }

    /// One batch per key/value shape family. A corgi column is homogeneous — every row of a
    /// column shares a shape — so the constructors are exercised one batch at a time rather than
    /// mixed into a single container: scalars (a bare leaf), tuples (a `Prod`), lists (a `List`,
    /// including an empty row), variants (a `Sum`, with per-arm payload shapes), and the nesting
    /// that puts one inside another.
    fn shape_families() -> Vec<(&'static str, Vec<Update>)> {
        let rows = |rows: &[(&str, &str, Time, Diff)]| rows.iter().map(|(k, v, t, d)| ((k.to_string(), v.to_string()), t.clone(), *d)).collect();
        vec![
            ("scalars", rows(&[
                ("7", "1", time(0, &[]), 1),
                ("-3", "9", time(1, &[2]), -4),
                (&i64::MIN.to_string(), &i64::MAX.to_string(), time(0, &[1, 1]), 7),
            ])),
            ("tuples", rows(&[
                ("tuple(1,2)", "tuple(3)", time(2, &[]), 2),
                ("tuple(1,3)", "tuple(-3)", time(0, &[0]), -1),
            ])),
            ("lists", rows(&[
                ("1", "list(3,4,5)", time(0, &[]), 1),
                ("2", "list()", time(0, &[7]), -2),
                ("3", "list(6)", time(1, &[]), 3),
            ])),
            ("variants", rows(&[
                ("inject(0,11)", "0", time(3, &[7, 7]), 5),
                ("inject(1,tuple(2,3))", "1", time(0, &[]), 1),
                ("inject(0,12)", "2", time(0, &[]), -1),
            ])),
            ("nested", rows(&[
                ("tuple(1,inject(0,5))", "list(1,2)", time(0, &[]), 1),
                ("tuple(2,inject(1,tuple(6,7)))", "list(3)", time(1, &[1]), -1),
            ])),
        ]
    }

    /// The declared shapes of each family: what a program's schema would pin.
    fn shapes_of(name: &str) -> (corgi::Shape, corgi::Shape) {
        use corgi::Shape::{Int, List, Prod, Sum};
        let u = || Int;
        let pair = || Prod(vec![u(), u()]);
        match name {
            "scalars" => (u(), u()),
            "tuples" => (pair(), Prod(vec![u()])),
            "lists" => (u(), List(Box::new(u()))),
            "variants" => (Sum(vec![u(), pair()]), u()),
            "nested" => (Prod(vec![u(), Sum(vec![u(), pair()])]), List(Box::new(u()))),
            other => panic!("no shapes for family {other}"),
        }
    }

    fn container_of(name: &str, updates: Vec<Update>) -> CorgiContainer {
        let (k, v) = shapes_of(name);
        CorgiContainer::from_updates(updates, &k, &v)
    }

    #[test]
    fn byte_diffs_survive_exchange() {
        let mut c = container_of("scalars", (0..3).map(|i| {
            ((i.to_string(), "0".into()), time(0, &[]), 1)
        }).collect());
        let frame = corgi::build(|h| h.u8(vec![1, 255, 7])).unwrap();
        c.diffs = super::Diffs::from_frame(frame);
        let back = round_trip(&c);
        assert_eq!(back.diffs.frame().encoded().unwrap(), c.diffs.frame().encoded().unwrap());
        assert_eq!(back.diffs.ints().as_ref(), &[1, 255, 7]);
        assert_eq!(&*back.diffs.negate().ints(), &[-1, -255, -7]);
    }

    /// Every update survives the round trip, with its time and diff, for every shape family.
    #[test]
    fn round_trip_preserves_updates() {
        for (name, updates) in shape_families() {
            let c = container_of(name, updates.clone());
            let back = round_trip(&c);
            assert_eq!(back.into_updates(), updates, "{name} did not survive the round trip");
        }
    }

    #[test]
    fn round_trip_nested_diffs() {
        use crate::runtime::fixtures::{ints, product};
        let mut c = CorgiContainer::default();
        c.keys = ints([0, 1]);
        c.vals = ints([9, 5]);
        c.times = crate::runtime::times::Times::new(&[time(1, &[0]), time(0, &[1])], 2);
        let pair = product(vec![ints([7, 0]), ints([0, -5])]);
        c.diffs = super::Diffs::from_frame(product(vec![ints([0, 1]), pair]));
        let back = round_trip(&c);
        assert_eq!(back.diffs, c.diffs);
        assert_eq!(back.times.to_vec(), c.times.to_vec());
    }

    /// An empty container is a legal message: timely can hand one to the encoder, and what comes
    /// back must be empty rather than malformed.
    #[test]
    fn round_trip_empty() {
        let c = CorgiContainer::default();
        let back = round_trip(&c);
        assert_eq!(back.into_updates(), Vec::new());
    }

    /// The columns themselves survive, not just the rows read back out: the decoded key column
    /// hashes row-for-row like the sender's, which is what the exchange relies on to place a key
    /// on the same worker after a round trip as before it.
    #[test]
    fn round_trip_preserves_column_hashes() {
        for (name, updates) in shape_families() {
            let c = container_of(name, updates);
            let (keys, vals, diffs) = (c.keys.clone(), c.vals.clone(), c.diffs.clone());
            let back = round_trip(&c);
            let mut h = corgi::Heap::new();
            for (sent, got, column) in [(&keys, &back.keys, "keys"), (&vals, &back.vals, "vals"), (diffs.frame(), back.diffs.frame(), "diffs")] {
                let a = sent.import(&mut h);
                let b = got.import(&mut h);
                assert_eq!(h.row_hashes(&a), h.row_hashes(&b), "{name} {column}");
                assert_eq!(sent.encoded().unwrap(), got.encoded().unwrap());
            }
        }
    }

    /// The payload scales with the data, not with a per-row framing tax: a thousand scalar keys
    /// cost their thousand words plus one header, which is the property the whole format exists
    /// for. (Times and diffs are genuinely per-row data and are counted separately.)
    #[test]
    fn key_columns_cost_their_payload() {
        // Span more than u32::MAX to exercise word storage at every supported width.
        let updates = (0..1000i64).map(|i| i << 32).map(|i| ((i.to_string(), (i * 2).to_string()), time(0, &[]), 1)).collect();
        let c = CorgiContainer::from_updates(updates, &corgi::Shape::Int, &corgi::Shape::Int);
        assert_eq!(c.keys.encoded().unwrap().len(), 32 + 8 * 1000);
        assert_eq!(c.vals.encoded().unwrap().len(), 32 + 8 * 1000);
    }
}
