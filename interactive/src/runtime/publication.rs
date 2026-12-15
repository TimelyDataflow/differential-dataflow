//! An escaping root owns its complete frame. Only the receive path copies
//! bytes into words. Publication transfers the writer's allocation.
use std::{borrow::Cow, sync::Arc};
use corgi::{Handle, Heap, Limits, ValidatedValue};

pub(crate) type Root = Arc<ValidatedValue<'static>>;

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

pub(crate) fn empty() -> Root {
    static EMPTY: std::sync::LazyLock<Root> = std::sync::LazyLock::new(|| build(|h| h.unit(0)));
    EMPTY.clone()
}

pub(crate) fn gather(root: &Root, rows: &[usize]) -> Root {
    let mut h = Heap::new();
    let v = root.import(&mut h);
    let selected = h.gather_rows(&v, rows);
    publish(&mut h, selected)
}

pub(crate) fn hashes(root: &Root) -> Vec<u64> {
    let mut h = Heap::new();
    let v = root.import(&mut h);
    h.row_hashes(&v)
}

pub(crate) fn pair<'h>(h: &mut Heap<'h>, keys: &'h Root, vals: &'h Root) -> Handle {
    let k = keys.import(h);
    let v = vals.import(h);
    h.prod([k, v])
}

#[cfg(test)]
pub(crate) mod fixtures {
    use super::*;

    pub(crate) fn ints(xs: impl IntoIterator<Item=i64>) -> Root {
        build(|h| h.i64(xs.into_iter().collect()))
    }
    pub(crate) fn floats(xs: Vec<f64>) -> Root { build(|h| h.f64(xs)) }
    pub(crate) fn unit(rows: usize) -> Root { build(|h| h.unit(rows)) }
    pub(crate) fn product(fields: Vec<Root>) -> Root {
        let mut h = Heap::new();
        let cols: Vec<_> = fields.iter().map(|v| v.import(&mut h)).collect();
        let v = h.prod(cols);
        publish(&mut h, v)
    }
    pub(crate) fn eval(g: &corgi::Graph<corgi::NumOp>, input: Root) -> Root {
        let mut h = Heap::new();
        let v = input.import(&mut h);
        let out = h.eval(g, v).unwrap();
        publish(&mut h, out)
    }
}
