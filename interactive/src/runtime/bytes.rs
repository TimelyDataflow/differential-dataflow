//! The wire format for a [`CorgiContainer`] — what a worker sends when a container crosses a
//! process boundary.
//!
//! Four columns and one framing header:
//!
//! ```text
//! u64 keys_len | u64 vals_len | u64 times_len | u64 algebra | keys | vals | times | diffs
//! ```
//!
//! * `keys` / `vals` go through the shared frame codec, which writes each leaf column as one contiguous
//!   run of its stored bytes. A batch of a million `(u64, u64)` keys is two headers and two 8 MB
//!   writes — no per-row framing, no per-row dispatch.
//! * `times` are a lane column ([`ColTimes`](crate::runtime::col_times::ColTimes)): the section is
//!   its lane count, its row count, and then each lane's words in turn.
//! * `diffs` occupy the rest of the message. The fourth header word names
//!   their algebra since sums and minima can have identical integer frames.
//!
//! Each section occupies whole 64-bit words, so an aligned buffer keeps every
//! section aligned. Exchange copies the four columns in contiguous runs.
//! Encoding rows with bincode would walk each key and value in every update.
//!
//! All workers must use the same encoding. The client feed and snapshot
//! protocols still carry signed integers.

use crate::shapes::Algebra;

use timely::bytes::arc::Bytes;
use timely::dataflow::channels::ContainerBytes;

use super::LOCAL;
use corgi::ValidatedValue;
use crate::runtime::col_times::ColTimes;
use crate::runtime::container::CorgiContainer;

/// The time section's size: `u64 lanes | u64 rows | lanes * rows` words.
fn times_len<T>(times: &ColTimes<T>) -> usize {
    16 + 8 * times.raw_lanes().len() * times.len()
}

fn write_times<T, W: std::io::Write>(times: &ColTimes<T>, writer: &mut W) {
    writer.write_all(&(times.raw_lanes().len() as u64).to_le_bytes()).unwrap();
    writer.write_all(&(times.len() as u64).to_le_bytes()).unwrap();
    for lane in times.raw_lanes() {
        for x in lane { writer.write_all(&x.to_le_bytes()).unwrap(); }
    }
}

fn read_times<T>(bytes: &[u8]) -> ColTimes<T> {
    assert!(bytes.len() >= 16);
    let (width, rows) = (header_word(bytes, 0), header_word(bytes, 1));
    assert_eq!(Some(bytes.len()), width.checked_mul(rows).and_then(|n| n.checked_mul(8)) .and_then(|n| n.checked_add(16)), "time section: {} bytes for {width} lanes of {rows} rows", bytes.len());
    let words: Vec<u64> = bytes[16..].chunks_exact(8).map(|c| u64::from_le_bytes(c.try_into().unwrap())).collect();
    let lanes = if rows == 0 { vec![Vec::new(); width] } else { words.chunks_exact(rows).map(<[u64]>::to_vec).collect() };
    ColTimes::from_raw_lanes(lanes, rows)
}

/// Read a `u64` word out of the framing header.
fn header_word(header: &[u8], i: usize) -> usize {
    u64::from_le_bytes(header[i * 8..i * 8 + 8].try_into().unwrap()).try_into().expect("length fits usize")
}

const SUM: u64 = 0;
const MIN: u64 = 1;
const PRESENT: u64 = 2;

impl<T> ContainerBytes for CorgiContainer<T> {
    fn from_bytes(mut bytes: Bytes) -> Self {
        assert!(bytes.len() >= 32);
        let header = bytes.extract_to(32);
        let (kl, vl, tl) = (header_word(&header, 0), header_word(&header, 1), header_word(&header, 2));
        let algebra = match header_word(&header, 3) as u64 {
            SUM => Algebra::Sum,
            MIN => Algebra::Min,
            PRESENT => Algebra::Present,
            tag => panic!("unknown diff algebra {tag}"),
        };
        let keys = std::sync::Arc::new(ValidatedValue::from_bytes(&bytes.extract_to(kl), LOCAL).expect("corgi key column decode"));
        let vals = std::sync::Arc::new(ValidatedValue::from_bytes(&bytes.extract_to(vl), LOCAL).expect("corgi val column decode"));
        let times: ColTimes<T> = read_times(&bytes.extract_to(tl));
        let frame = ValidatedValue::from_bytes(&bytes, LOCAL).expect("corgi diff column decode");

        // The four columns are one table, so they must agree on how many rows it has. Checking
        // that here is not ceremony — it is the only layer that knows the answer.
        //
        // validation guarantees a structurally sound root, but not a *small* one: the
        // payload-free constructors declare rows without spending bytes, so a `Unit` can name a
        // trillion rows in a short header and nothing inside corgi can call that wrong. The time
        // column can. It is stored per row, so its length is the row count this message actually
        // paid for, and every other column has to match it.
        //
        // What this does not reach is a claim nested *under a `List`*, where flattening
        // legitimately multiplies and the row count no longer bounds the element count. That is
        // the sender's honesty, which is the boundary a cluster-internal exchange accepts anyway;
        // a caller that wants a hard ceiling has `ValidatedValue::max_node_rows`.
        let rows = times.len();
        assert_eq!(frame.len(), rows, "corgi container: {} diffs for {rows} times", frame.len());
        assert_eq!(keys.len(), rows, "corgi container: {} keys for {rows} times", keys.len());
        assert_eq!(vals.len(), rows, "corgi container: {} vals for {rows} times", vals.len());
        let diffs = algebra.diffs(std::sync::Arc::new(frame));
        CorgiContainer { keys, vals, times, diffs }
    }

    fn length_in_bytes(&self) -> usize {
        let diffs = self.diffs.frame().encoded().unwrap();
        32 + self.keys.encoded().unwrap().len()
           + self.vals.encoded().unwrap().len()
           + times_len(&self.times)
           + diffs.len()
    }

    fn into_bytes<W: std::io::Write>(&self, writer: &mut W) {
        let diffs = self.diffs.frame().encoded().unwrap();
        let keys = self.keys.encoded().unwrap();
        let vals = self.vals.encoded().unwrap();
        let header = [
            keys.len() as u64,
            vals.len() as u64,
            times_len(&self.times) as u64,
            match self.diffs.algebra() { Algebra::Sum => SUM, Algebra::Min => MIN, Algebra::Present => PRESENT },
        ];
        for l in header {
            writer.write_all(&l.to_le_bytes()).unwrap();
        }
        writer.write_all(&keys).unwrap();
        writer.write_all(&vals).unwrap();
        write_times(&self.times, writer);
        writer.write_all(&diffs).unwrap();
    }
}

#[cfg(test)]
mod test {
    use timely::dataflow::channels::ContainerBytes;

    use crate::runtime::container::CorgiContainer;
    use crate::ir::{Diff, Time};
    use crate::runtime::diffs::Diffs;

    type Update = ((String, String), Time, Diff);

    /// Serialize through the same two-step timely uses (size, then write) and decode the result,
    /// checking that the promised size is the size delivered.
    fn round_trip(c: &CorgiContainer<Time>) -> CorgiContainer<Time> {
        let len = c.length_in_bytes();
        let mut buf: Vec<u8> = Vec::with_capacity(len);
        c.into_bytes(&mut buf);
        assert_eq!(buf.len(), len, "length_in_bytes disagrees with into_bytes");
        assert_eq!(buf.len() % 8, 0, "encoding is not word-aligned");
        let bytes = timely::bytes::arc::BytesMut::from(buf).freeze();
        <CorgiContainer<Time> as ContainerBytes>::from_bytes(bytes)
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

    fn container_of(name: &str, updates: Vec<Update>) -> CorgiContainer<Time> {
        let (k, v) = shapes_of(name);
        CorgiContainer::from_updates(updates, &k, &v)
    }

    #[test]
    fn presence_survives_exchange() {
        let mut c = container_of("scalars", (0..3).map(|i| {
            ((i.to_string(), "0".into()), time(0, &[]), 1)
        }).collect());
        c.diffs = Diffs::present(3);
        assert_eq!(round_trip(&c).diffs, c.diffs);
        assert_eq!(c.diffs.frame().encoded().unwrap().len(), Diffs::present(10000).frame().encoded().unwrap().len());
    }

    #[test]
    fn minimum_survives_exchange() {
        let mut c = container_of("scalars", (0..3).map(|i| {
            ((i.to_string(), "0".into()), time(0, &[]), 1)
        }).collect());
        c.diffs = Diffs::from(vec![0, 4, 9]).into_min();
        assert_eq!(round_trip(&c).diffs, c.diffs);
    }

    fn decode_with_tag(tag: u64) {
        let c = container_of("scalars", vec![(("1".into(), "0".into()), time(0, &[]), 1)]);
        let mut buf = Vec::new();
        c.into_bytes(&mut buf);
        buf[24..32].copy_from_slice(&tag.to_le_bytes());
        CorgiContainer::<Time>::from_bytes(timely::bytes::arc::BytesMut::from(buf).freeze());
    }

    #[test]
    #[should_panic(expected = "unknown diff algebra")]
    fn reject_unknown_algebra() { decode_with_tag(3); }

    #[test]
    #[should_panic(expected = "unexpected difference shape")]
    fn reject_integer_presence() { decode_with_tag(super::PRESENT); }

    #[test]
    fn byte_diffs_survive_exchange() {
        let mut c = container_of("scalars", (0..3).map(|i| {
            ((i.to_string(), "0".into()), time(0, &[]), 1)
        }).collect());
        let frame = corgi::build(|h| h.u8(vec![1, 255, 7])).unwrap();
        c.diffs = Diffs::from_frame(frame);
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
        let mut c = CorgiContainer::<Time>::default();
        c.keys = ints([0, 1]);
        c.vals = ints([9, 5]);
        c.times = [time(1, &[0]), time(0, &[1])].into_iter().collect();
        let pair = product(vec![ints([7, 0]), ints([0, -5])]);
        c.diffs = Diffs::from_frame(product(vec![ints([0, 1]), pair]));
        let back = round_trip(&c);
        assert_eq!(back.diffs, c.diffs);
        assert_eq!(back.times.to_vec(), c.times.to_vec());
    }

    /// An empty container is a legal message: timely can hand one to the encoder, and what comes
    /// back must be empty rather than malformed.
    #[test]
    fn round_trip_empty() {
        let c = CorgiContainer::<Time>::default();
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
        let c = CorgiContainer::<Time>::from_updates(updates, &corgi::Shape::Int, &corgi::Shape::Int);
        assert_eq!(c.keys.encoded().unwrap().len(), 32 + 8 * 1000);
        assert_eq!(c.vals.encoded().unwrap().len(), 32 + 8 * 1000);
    }
}
