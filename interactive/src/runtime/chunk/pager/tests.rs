use super::*;
use crate::runtime::{container::CorgiContainer, diffs::Diffs, fixtures as f, times::Times};
use differential_dataflow::trace::chunk::ChunkBatch;

fn chunk(n: usize) -> CorgiChunk {
    CorgiChunk::from_columns(
        f::ints(0..n as i64),
        f::unit(n),
        Times::from_lanes(vec![(0..n as u64).collect()], n).unwrap(),
        vec![1; n].into(),
    )
}

#[test]
fn pin_before_settle_survives_its_handles() {
    let pool = Rc::new(RefCell::new(Pool::new(0)));
    let chunk = chunk(10);
    let alias = chunk.clone();
    let pin = chunk.full();
    enroll(&chunk.entry, &pool);
    enroll(&alias.entry, &pool);
    assert_eq!(pool.borrow().used, size(&pin));
    assert_eq!(pool.borrow().store.written_bytes, 0);
    drop((chunk, alias));
    assert_eq!(pin.keys().root().ints().as_ref(), &[0, 1, 2, 3, 4, 5, 6, 7, 8, 9]);
    drop(pin);
    assert_eq!(pool.borrow().store.written_bytes, 0);
    assert_eq!(pool.borrow().used, 0);
}

#[test]
fn sparse_reads_reuse_pins_and_skip_intervening_blocks() {
    let pool = Rc::new(RefCell::new(Pool::new(0)));
    let chunk = chunk(65536);
    enroll(&chunk.entry, &pool);
    let written = pool.borrow().store.written_bytes;
    assert!(written > 0);
    let batches = [Rc::new(ChunkBatch::new(vec![chunk.clone()]))];
    let mut pins = CorgiChunk::pin_batches(&batches, &[1, 1, 65535]);
    drop(batches);
    assert_eq!(pins.len(), 2);
    assert_eq!(pool.borrow().store.reads, 2);
    assert!(pool.borrow().store.read_bytes < written);
    selected(&chunk.entry, &[1], &mut pins);
    assert!(std::ptr::eq(&*pins[0], &*pins[2]));
    assert_eq!(pool.borrow().store.reads, 2);
    let whole = chunk.full();
    assert_eq!(whole.times().len(), 65536);
    assert_eq!(pool.borrow().store.reads, 3);
    drop(whole);
    assert_eq!(pins[0].keys().root().ints()[1], 1);
    drop(pins);
    assert_eq!(pool.borrow().store.written_bytes, written);
    drop(chunk);
    assert_eq!(pool.borrow().used, 0);
}

#[test]
fn shared_endpoint_across_blocks_preserves_collisions_times_and_product_diffs() {
    // One deliberately colliding routing identifier spans many blocks.
    let n = 8192;
    let ids = (0..n as i64).collect::<Vec<_>>();
    let product = || f::product(vec![f::ints(ids.iter().copied()), f::unit(n)]);
    let times = Times::from_lanes(vec![vec![5; n], (0..n as u64).collect()], n).unwrap();
    let diffs = Diffs::from_frame(f::product(vec![f::ints(ids.iter().copied()), f::ints(vec![-1; n])]));
    let columns = CorgiContainer { keys: product(), vals: f::unit(n), times, diffs };
    let chunk =
        CorgiChunk::from_indexed(Indexed { columns: columns.clone(), hashes: Some(vec![u64::MAX; n]) });
    let pool = Rc::new(RefCell::new(Pool::new(0)));
    enroll(&chunk.entry, &pool);
    let mut pins = Vec::new();
    selected(&chunk.entry, &[i64::MIN], &mut pins);
    assert!(pins.is_empty());
    selected(&chunk.entry, &[i64::MAX], &mut pins);
    assert!(pins.len() > 1);
    assert_eq!(pool.borrow().store.reads, 1);
    assert_eq!(pins.iter().map(|p| p.times().len()).sum::<usize>(), n);
    assert!(pins.iter().all(|p| p.hashes.as_ref().unwrap().iter().all(|h| *h == u64::MAX)));
    let full = chunk.full();
    assert_eq!(full.times(), &columns.times);
    assert_eq!(full.columns.diffs, columns.diffs);
    assert!(full.keys() == &columns.keys);
    assert_eq!(full.hashes.as_ref().unwrap(), &vec![u64::MAX; n]);
}

#[test]
fn idle_frames_are_charged_once_and_leave_on_last_drop() {
    let chunk = chunk(10);
    let limit = size(&chunk.full());
    let pool = Rc::new(RefCell::new(Pool::new(limit)));
    enroll(&chunk.entry, &pool);
    let first = chunk.full();
    let second = chunk.full();
    assert!(pool.borrow().idle.is_empty());
    drop(first);
    assert!(pool.borrow().idle.is_empty());
    drop(second);
    assert_eq!(pool.borrow().idle.len(), 1);
    assert_eq!(pool.borrow().used, limit);
    drop(chunk);
    assert!(pool.borrow().idle.is_empty());
    assert_eq!(pool.borrow().used, 0);
}
