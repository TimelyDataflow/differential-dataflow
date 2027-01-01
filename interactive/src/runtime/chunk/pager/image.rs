//! A chunk occupies one extent. Each block holds the ordinary exchange encoding
//! of the four columns, followed by any routing hashes in their original order.
//! Offsets below are in the packed file image, independent of VM page size.

use super::{Indexed, Store};
use crate::runtime::{
    container::{concat, CorgiContainer},
    diffs::Diffs,
    times::Times,
};
use corgi::{publish, Heap, Lens, Root};
use std::ops::Range;
use timely::bytes::arc::BytesMut;
use timely::dataflow::channels::ContainerBytes;

const BLOCK_TARGET: usize = 16 * 1024;
const READ_LIMIT: usize = 256 * 1024;

pub(super) fn size(data: &Indexed) -> usize {
    data.columns.length_in_bytes() + data.hashes.as_ref().map_or(0, |h| size_of_val(&h[..]))
}

struct Block {
    lo: i64,
    hi: i64,
    rows: usize,
    end: usize,
    // Zero means that LZ4 didn't help and we kept the original bytes.
    uncompressed: usize,
}

pub(super) struct Image {
    offset: u64,
    blocks: Box<[Block]>,
    hashed: bool,
}

fn columns([keys, vals, times, diffs]: [Root; 4]) -> CorgiContainer {
    CorgiContainer { keys, vals, times: Times::from_frame(times), diffs: Diffs::from_frame(diffs) }
}

impl Image {
    pub(super) fn spill(data: &Indexed, store: &mut Store) -> Self {
        // Spread rows evenly by average size. One row can exceed the target.
        let rows = data.times().len();
        let step = rows.div_ceil(size(data).div_ceil(BLOCK_TARGET));
        let mut heap = Heap::new();
        let frames = data.columns.frames().map(|root| root.import(&mut heap));
        let mut blocks = Vec::new();
        let mut bytes = Vec::new();
        let mut raw = Vec::new();
        let ids = data.ids();
        for start in (0..rows).step_by(step) {
            let end = (start + step).min(rows);
            let n = end - start;
            raw.clear();
            if n == rows {
                data.columns.into_bytes(&mut raw);
            } else {
                let part = columns(frames.each_ref().map(|frame| {
                    let part = heap.gather_spans(&[frame], &[0], &[start], Lens::All(n));
                    publish(&mut heap, part).unwrap()
                }));
                part.into_bytes(&mut raw);
            }
            if let Some(hashes) = &data.hashes {
                for hash in &hashes[start..end] {
                    raw.extend_from_slice(&hash.to_le_bytes());
                }
            }

            let compressed = lz4_flex::block::compress(&raw);
            let uncompressed = if compressed.len() < raw.len() {
                bytes.extend_from_slice(&compressed);
                raw.len()
            } else {
                bytes.extend_from_slice(&raw);
                0
            };
            let [lo, hi] =
                corgi::with_offsets!(ids, |xs| { [xs[start], xs[end - 1]].map(|offset| ids.value(offset)) });
            blocks.push(Block { lo, hi, rows: n, end: bytes.len(), uncompressed });
        }
        let offset = store.write(&bytes).expect("write DDIR spill image");
        Self { offset, blocks: blocks.into_boxed_slice(), hashed: data.hashes.is_some() }
    }

    pub(super) fn directory_bytes(&self) -> usize {
        size_of_val(&*self.blocks)
    }

    fn start(&self, block: usize) -> usize {
        if block == 0 {
            0
        } else {
            self.blocks[block - 1].end
        }
    }

    pub(super) fn free(&self, store: &mut Store) {
        store.free(self.offset, self.blocks.last().unwrap().end);
    }

    /// Bounds are inclusive. An identifier at a cut can occur in both
    /// blocks, and a long run can extend through any number of blocks.
    pub(super) fn select<'a>(&'a self, mut ids: &'a [i64]) -> impl Iterator<Item = usize> + 'a {
        let mut i = 0;
        std::iter::from_fn(move || {
            while let Some(&id) = ids.first() {
                i += self.blocks[i..].partition_point(|block| block.hi < id);
                let block = self.blocks.get(i)?;
                ids = &ids[ids.partition_point(|&x| x < block.lo)..];
                i += 1;
                if ids.first().is_some_and(|&x| x <= block.hi) {
                    return Some(i - 1);
                }
            }
            None
        })
    }

    pub(super) fn fits(&self, first: usize, next: usize) -> bool {
        self.blocks[next].end - self.start(first) <= READ_LIMIT
    }

    pub(super) fn read(&self, range: Range<usize>, store: &mut Store) -> Vec<u8> {
        let start = self.start(range.start);
        let len = self.start(range.end) - start;
        store.read(self.offset + start as u64, len).expect("read DDIR spill image")
    }

    pub(super) fn decode(&self, bytes: &[u8], first: usize, index: usize) -> Indexed {
        let base = self.start(first);
        let block = &self.blocks[index];
        let stored = &bytes[self.start(index) - base..block.end - base];
        let mut raw = if block.uncompressed == 0 {
            stored.to_vec()
        } else {
            let raw =
                lz4_flex::block::decompress(stored, block.uncompressed).expect("decode DDIR spill block");
            assert_eq!(raw.len(), block.uncompressed);
            raw
        };
        let hashes = self.hashed.then(|| {
            let split = raw.len() - block.rows * size_of::<u64>();
            let hashes = raw[split..]
                .chunks_exact(8)
                .map(|word| u64::from_le_bytes(word.try_into().unwrap()))
                .collect();
            raw.truncate(split);
            hashes
        });
        let columns = CorgiContainer::from_bytes(BytesMut::from(raw).freeze());
        assert_eq!(columns.times.len(), block.rows);
        Indexed { columns, hashes }
    }

    /// Scans and maintenance use one contiguous read and one pin.
    pub(super) fn full(&self, store: &mut Store) -> Indexed {
        let range = 0..self.blocks.len();
        let bytes = self.read(range.clone(), store);
        if range.len() == 1 {
            return self.decode(&bytes, 0, 0);
        }
        let parts: Vec<_> = range.map(|i| self.decode(&bytes, 0, i)).collect();
        let mut heap = Heap::new();
        let inputs = std::array::from_fn(|i| {
            parts.iter().map(|part| part.columns.frames()[i].import(&mut heap)).collect()
        });
        let result = concat(&mut heap, inputs);
        let columns = columns(result.map(|frame| publish(&mut heap, frame).unwrap()));
        let hashes = self
            .hashed
            .then(|| parts.iter().flat_map(|part| part.hashes.as_ref().unwrap().iter().copied()).collect());
        Indexed { columns, hashes }
    }
}
