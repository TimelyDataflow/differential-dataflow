use corgi::{Root, Heap, build, publish};

pub(crate) fn ints(xs: impl IntoIterator<Item=i64>) -> Root {
    build(|h| h.i64(xs.into_iter().collect())).unwrap()
}
pub(crate) fn floats(xs: Vec<f64>) -> Root { build(|h| h.f64(xs)).unwrap() }
pub(crate) fn unit(rows: usize) -> Root { build(|h| h.unit(rows)).unwrap() }
pub(crate) fn product(fields: Vec<Root>) -> Root {
    let mut h = Heap::new();
    let cols: Vec<_> = fields.iter().map(|v| v.import(&mut h)).collect();
    let v = h.prod(cols);
    publish(&mut h, v).unwrap()
}
