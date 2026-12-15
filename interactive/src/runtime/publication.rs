//! An escaping root owns its complete frame. Only the receive path copies
//! bytes into words. Publication transfers the writer's allocation.
use std::{borrow::Cow, sync::Arc};
use corgi::{Handle, Heap, Limits, ValidatedValue};

pub type Root = Arc<ValidatedValue<'static>>;

const LOCAL: Limits = Limits { input_bytes: usize::MAX, nodes: usize::MAX,
    rows: usize::MAX, loaded_bytes: usize::MAX, depth: 128 };

pub(crate) fn publish(h: &mut Heap, v: Handle) -> Root {
    let words = corgi::write(h, &v, LOCAL).expect("publishable column");
    h.release(v);
    Arc::new(ValidatedValue::from_words(words, LOCAL).expect("writer produced invalid frame"))
}

pub(crate) fn receive(bytes: &[u8], limits: Limits) -> Result<Root, String> {
    if bytes.len() % 8 != 0 || bytes.len() > limits.input_bytes {
        return Err("invalid column length".into());
    }
    let words = bytes.chunks_exact(8).map(|w| u64::from_ne_bytes(w.try_into().unwrap())).collect();
    Ok(Arc::new(ValidatedValue::from_words(words, limits)?))
}

pub(crate) fn internal(bytes: &[u8]) -> Result<Root, String> {
    receive(bytes, LOCAL)
}

pub(crate) fn image(root: &Root) -> Cow<'_, [u8]> {
    if let Some(bytes) = root.image() { return Cow::Borrowed(bytes); }
    let mut h = Heap::new();
    let v = root.import(&mut h);
    let words = corgi::write(&mut h, &v, LOCAL).expect("serializable column");
    Cow::Owned(words.into_iter().flat_map(u64::to_ne_bytes).collect())
}

pub(crate) fn build(f: impl FnOnce(&mut Heap) -> Handle) -> Root {
    let mut h = Heap::new();
    let v = f(&mut h);
    publish(&mut h, v)
}
