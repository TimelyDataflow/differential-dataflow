//! Experimental, synchronous spill of settled chunks. Each thread owns a pool.
//! The first eviction writes one immutable image. Whole reads reassemble it,
//! while keyed reads can hold individual blocks, each with its own lifetime.
//! See interactive/PAGER.md for the experiment's scope and limitations.

mod image;
mod store;

use super::{CorgiChunk, Entry, Indexed};
use image::{size, Image};
use std::cell::{OnceCell, RefCell};
use std::collections::BTreeMap;
use std::rc::{Rc, Weak};
use store::Store;

thread_local! {
    static POOL: Option<Rc<RefCell<Pool>>> = match std::env::var_os("DDIR_RAM_BUDGET") {
        None => None,
        Some(value) => {
            let limit = value.to_str().and_then(|s| s.parse().ok())
                .expect("DDIR_RAM_BUDGET must be a byte count per worker");
            Some(Rc::new(RefCell::new(Pool::new(limit))))
        }
    };
}

/// A whole copy and some of its blocks may be pinned concurrently.
/// They have independent row positions and both count toward the budget.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
enum Key {
    Whole,
    Block(usize),
}

struct Frame {
    data: Rc<Indexed>,
    idle: Option<u64>,
}

impl Frame {
    fn new(data: Indexed) -> Self {
        Self { data: Rc::new(data), idle: None }
    }
}

/// Only settled pages join a pool. An unregistered page holds just Whole.
pub(super) struct Page {
    pool: OnceCell<Rc<RefCell<Pool>>>,
    image: OnceCell<Image>,
    frames: RefCell<BTreeMap<Key, Frame>>,
}

impl Page {
    pub(super) fn new(data: Indexed) -> Self {
        Self {
            pool: OnceCell::new(),
            image: OnceCell::new(),
            frames: RefCell::new(BTreeMap::from([(Key::Whole, Frame::new(data))])),
        }
    }
}

#[derive(Default)]
struct Pool {
    limit: usize,
    // Encoded sizes of resident columns and hashes, plus block directories.
    used: usize,
    clock: u64,
    idle: BTreeMap<u64, (Weak<Entry>, Key)>,
    store: Store,
}

impl Pool {
    fn new(limit: usize) -> Self {
        Self { limit, ..Self::default() }
    }

    fn release(&mut self, entry: &Rc<Entry>, key: Key) {
        let mut frames = entry.data.frames.borrow_mut();
        let frame = frames.get_mut(&key).unwrap();
        // The frame and its pins are the only owners of the Indexed value.
        if Rc::strong_count(&frame.data) == 1 {
            self.clock += 1;
            assert!(frame.idle.replace(self.clock).is_none());
            self.idle.insert(self.clock, (Rc::downgrade(entry), key));
        }
    }

    // Oldest idle first. Pins and directories alone can exceed the target.
    fn trim(&mut self) {
        while self.used > self.limit {
            let Some((_, (weak, key))) = self.idle.pop_first() else { break };
            let entry = weak.upgrade().expect("dead entries must leave the idle queue");
            let page = &entry.data;
            let frame = page.frames.borrow_mut().remove(&key).unwrap();
            assert_eq!(Rc::strong_count(&frame.data), 1);
            self.used -= size(&frame.data);
            page.image.get_or_init(|| {
                assert_eq!(key, Key::Whole);
                let image = Image::spill(&frame.data, &mut self.store);
                self.used += image.directory_bytes();
                image
            });
        }
    }
}

impl Drop for Page {
    fn drop(&mut self) {
        let Some(pool) = self.pool.get() else { return };
        let mut pool = pool.borrow_mut();
        for frame in self.frames.get_mut().values() {
            if let Some(ticket) = frame.idle {
                pool.idle.remove(&ticket);
            }
            pool.used -= size(&frame.data);
        }
        if let Some(image) = self.image.get() {
            pool.used -= image.directory_bytes();
            image.free(&mut pool.store);
        }
    }
}

/// pack_by_weight may pass an already settled chunk through unchanged.
pub(super) fn seal(chunk: CorgiChunk) -> CorgiChunk {
    if chunk.entry.rows != 0 {
        POOL.with(|pool| {
            if let Some(pool) = pool {
                enroll(&chunk.entry, pool);
            }
        });
    }
    chunk
}

fn enroll(entry: &Rc<Entry>, pool: &Rc<RefCell<Pool>>) {
    let page = &entry.data;
    if page.pool.set(Rc::clone(pool)).is_ok() {
        let mut pool = pool.borrow_mut();
        pool.used += size(&page.frames.borrow()[&Key::Whole].data);
        pool.release(entry, Key::Whole);
        pool.trim();
    }
}

/// An open read. Row positions are valid for the lifetime of this pin.
#[must_use]
pub struct Pinned(pub(super) Rc<Entry>, Key, Option<Rc<Indexed>>);

impl std::ops::Deref for Pinned {
    type Target = Indexed;
    fn deref(&self) -> &Indexed {
        self.2.as_deref().unwrap()
    }
}

impl Drop for Pinned {
    fn drop(&mut self) {
        // If this pin is the last owner the whole page is about to go away.
        // Don't spill a dead chunk just to meet the budget.
        if Rc::strong_count(&self.0) == 1 {
            return;
        }
        if let Some(pool) = self.0.data.pool.get() {
            drop(self.2.take());
            let mut pool = pool.borrow_mut();
            pool.release(&self.0, self.1);
            pool.trim();
        }
    }
}

fn pin(entry: &Rc<Entry>, key: Key, frame: &mut Frame) -> Pinned {
    if let Some(ticket) = frame.idle.take() {
        entry.data.pool.get().unwrap().borrow_mut().idle.remove(&ticket);
    }
    Pinned(Rc::clone(entry), key, Some(Rc::clone(&frame.data)))
}

pub(super) fn full(entry: &Rc<Entry>) -> Pinned {
    let page = &entry.data;
    let mut frames = page.frames.borrow_mut();
    let frame = frames.entry(Key::Whole).or_insert_with(|| {
        let mut pool = page.pool.get().unwrap().borrow_mut();
        let data = page.image.get().unwrap().full(&mut pool.store);
        pool.used += size(&data);
        Frame::new(data)
    });
    let result = pin(entry, Key::Whole, frame);
    drop(frames);
    if let Some(pool) = page.pool.get() {
        pool.borrow_mut().trim();
    }
    result
}

/// Append pins in directory order. A read can cover several adjacent misses,
/// but a cached block breaks the run and each block keeps its own pin.
pub(super) fn selected(entry: &Rc<Entry>, ids: &[i64], pins: &mut Vec<Pinned>) {
    let page = &entry.data;
    if page.frames.borrow().contains_key(&Key::Whole) {
        pins.push(full(entry));
        return;
    }
    let image = page.image.get().unwrap();
    let pool = page.pool.get().unwrap();
    let mut frames = page.frames.borrow_mut();
    let mut selected = image.select(ids).peekable();
    while let Some(first) = selected.next() {
        if let Some(frame) = frames.get_mut(&Key::Block(first)) {
            pins.push(pin(entry, Key::Block(first), frame));
            continue;
        }
        let mut end = first + 1;
        while selected.peek() == Some(&end)
            && !frames.contains_key(&Key::Block(end))
            && image.fits(first, end)
        {
            selected.next();
            end += 1;
        }
        let mut pool = pool.borrow_mut();
        let bytes = image.read(first..end, &mut pool.store);
        for block in first..end {
            let data = image.decode(&bytes, first, block);
            pool.used += size(&data);
            let mut frame = Frame::new(data);
            let key = Key::Block(block);
            pins.push(pin(entry, key, &mut frame));
            assert!(frames.insert(key, frame).is_none());
        }
    }
    drop(frames);
    pool.borrow_mut().trim();
}

#[cfg(test)]
mod tests;
