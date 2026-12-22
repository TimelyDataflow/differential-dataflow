//! The wire format for a [`CorgiContainer`] — what a worker sends when a container crosses a
//! process boundary.
//!
//! Four columns, four encoders, one framing header:
//!
//! ```text
//! u64 keys_len | u64 vals_len | u64 times_len | u64 diffs_len | keys | vals | times | diffs
//! ```
//!
//! * `keys` / `vals` go through the shared frame codec, which writes each leaf column as one contiguous
//!   run of its stored bytes. A batch of a million `(u64, u64)` keys is two headers and two 8 MB
//!   writes — no per-row framing, no per-row dispatch.
//! * `times` are a lane column ([`ColTimes`](crate::runtime::col_times::ColTimes)): the section is
//!   its lane count, its row count, and then each lane's words in turn.
//! * `diffs` go through `columnar`'s [`Stash`], the same encoder DD's own columnar updates use.
//!
//! Every section is a whole number of 64-bit words, so each begins 8-aligned in an 8-aligned
//! buffer — which is what lets `Stash::try_from_bytes` install the received bytes directly rather
//! than relocating them.
//!
//! The comparison worth keeping in view: a `Vec<((Row, Row), T, R)>` of rows reaches the
//! wire through `bincode`, which walks every `Value` of every row and emits varints. This walks
//! four columns and emits memcpys. That difference is the whole reason a columnar exchange is
//! worth building.
//!
//! **Known cost.** `length_in_bytes` and `into_bytes` are separate calls on `&self`, and the
//! diff column must be built to be measured, so it is built twice. Keys, values and times do not
//! have this problem: a root already knows its frame size, and the time section's
//! size follows from the lane and row counts.

use columnar::Columnar;
use columnar::bytes::stash::Stash;

use timely::bytes::arc::Bytes;
use timely::dataflow::channels::ContainerBytes;

use super::LOCAL;
use corgi::ValidatedValue;
use crate::runtime::col_times::ColTimes;
use crate::runtime::container::CorgiContainer;

/// A columnar column of `T` backed either by an owned container or by received bytes.
type ColStash<T> = Stash<<T as Columnar>::Container, Bytes>;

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

/// Read a `u64` length word out of the framing header.
fn header_word(header: &[u8], i: usize) -> usize {
    u64::from_le_bytes(header[i * 8..i * 8 + 8].try_into().unwrap()).try_into().expect("length fits usize")
}

/// Materialize a received column as owned values. This is the one place the decode pays per row:
/// `Vec<T>` owns its elements, so a `T` has to be reconstructed for each.
fn to_owned_vec<T: Columnar>(stash: &ColStash<T>) -> Vec<T> {
    use columnar::{Index, Len};
    let borrowed = stash.borrow();
    (0..borrowed.len()).map(|i| <T as Columnar>::into_owned(borrowed.get(i))).collect()
}

impl<T, R: Columnar> ContainerBytes for CorgiContainer<T, R> {
    fn from_bytes(mut bytes: Bytes) -> Self {
        assert!(bytes.len() >= 32);
        let header = bytes.extract_to(32);
        let (kl, vl, tl, dl) = (header_word(&header, 0), header_word(&header, 1), header_word(&header, 2), header_word(&header, 3));

        assert_eq!([kl, vl, tl, dl].into_iter().try_fold(0usize, usize::checked_add), Some(bytes.len()));
        let keys = std::sync::Arc::new(ValidatedValue::from_bytes(&bytes.extract_to(kl), LOCAL).expect("corgi key column decode"));
        let vals = std::sync::Arc::new(ValidatedValue::from_bytes(&bytes.extract_to(vl), LOCAL).expect("corgi val column decode"));
        let times: ColTimes<T> = read_times(&bytes.extract_to(tl));
        let diffs: ColStash<R> = Stash::try_from_bytes(bytes.extract_to(dl)).expect("diff column decode");
        let container = CorgiContainer { keys, vals, times, diffs: to_owned_vec(&diffs) };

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
        let rows = container.times.len();
        assert_eq!(container.diffs.len(), rows, "corgi container: {} diffs for {rows} times", container.diffs.len());
        assert_eq!(container.keys.len(), rows, "corgi container: {} keys for {rows} times", container.keys.len());
        assert_eq!(container.vals.len(), rows, "corgi container: {} vals for {rows} times", container.vals.len());
        container
    }

    fn length_in_bytes(&self) -> usize {
        let diffs: ColStash<R> = Stash::Typed(R::as_columns(self.diffs.iter()));
        32 + self.keys.encoded().unwrap().len()
           + self.vals.encoded().unwrap().len()
           + times_len(&self.times)
           + diffs.length_in_bytes()
    }

    fn into_bytes<W: std::io::Write>(&self, writer: &mut W) {
        let diffs: ColStash<R> = Stash::Typed(R::as_columns(self.diffs.iter()));
        let keys = self.keys.encoded().unwrap();
        let vals = self.vals.encoded().unwrap();
        let lens = [
            keys.len() as u64,
            vals.len() as u64,
            times_len(&self.times) as u64,
            diffs.length_in_bytes() as u64,
        ];
        for l in lens {
            writer.write_all(&l.to_le_bytes()).unwrap();
        }
        writer.write_all(&keys).unwrap();
        writer.write_all(&vals).unwrap();
        write_times(&self.times, writer);
        diffs.write_bytes(writer).unwrap();
    }
}

#[cfg(test)]
mod test {
    use timely::dataflow::channels::ContainerBytes;

    use crate::runtime::container::CorgiContainer;
    use crate::ir::{Diff, Time};

    type Update = ((String, String), Time, Diff);

    /// Serialize through the same two-step timely uses (size, then write) and decode the result,
    /// checking that the promised size is the size delivered.
    fn round_trip(c: &CorgiContainer<Time, Diff>) -> CorgiContainer<Time, Diff> {
        let len = c.length_in_bytes();
        let mut buf: Vec<u8> = Vec::with_capacity(len);
        c.into_bytes(&mut buf);
        assert_eq!(buf.len(), len, "length_in_bytes disagrees with into_bytes");
        assert_eq!(buf.len() % 8, 0, "encoding is not word-aligned");
        let bytes = timely::bytes::arc::BytesMut::from(buf).freeze();
        <CorgiContainer<Time, Diff> as ContainerBytes>::from_bytes(bytes)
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

    fn container_of(name: &str, updates: Vec<Update>) -> CorgiContainer<Time, Diff> {
        let (k, v) = shapes_of(name);
        CorgiContainer::from_updates(updates, &k, &v)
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

    /// An empty container is a legal message: timely can hand one to the encoder, and what comes
    /// back must be empty rather than malformed.
    #[test]
    fn round_trip_empty() {
        let c = CorgiContainer::<Time, Diff>::default();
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
            let (keys, vals) = (c.keys.clone(), c.vals.clone());
            let back = round_trip(&c);
            let mut h = corgi::Heap::new();
            for (sent, got, column) in [(&keys, &back.keys, "keys"), (&vals, &back.vals, "vals")] {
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
        let c = CorgiContainer::<Time, Diff>::from_updates(updates, &corgi::Shape::Int, &corgi::Shape::Int);
        assert_eq!(c.keys.encoded().unwrap().len(), 32 + 8 * 1000);
        assert_eq!(c.vals.encoded().unwrap().len(), 32 + 8 * 1000);
    }
}
