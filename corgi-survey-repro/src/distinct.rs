// The leaf columns of a corgi value, and exact counts over them. Self-contained (corgi and std
// only), so that the capture patch for DDIR can inline it (`capture/apply_distinct.py`).

/// The leaf columns of `v`, each named by its path from `name`: a product's fields are `.0`, `.1`,
/// and so on; a list gives its row lengths (`.len`) and its elements (`[]`); a sum gives its tags
/// (`.tag`) and each lane (`|0`, `|1`, ...). Integers are read as `i64`, floats by their bits. A
/// unit column has no leaf.
pub fn leaves(name: &str, v: &corgi::Value, out: &mut Vec<(String, Vec<i64>)>) {
    use corgi::Value;
    match v {
        Value::Prim(_) => {
            let xs = match v.as_i64("leaf") {
                Ok(xs) => xs.into_owned(),
                Err(_) => v.as_f64("leaf").unwrap().into_iter().map(|f| f.to_bits() as i64).collect(),
            };
            out.push((name.to_string(), xs));
        }
        Value::Prod(fields) => for (i, f) in fields.iter().enumerate() { leaves(&format!("{name}.{i}"), f, out) },
        Value::List(bounds, elems) => {
            let mut prev = 0;
            let lens = bounds.to_vec().into_iter().map(|e| { let l = e - prev; prev = e; l as i64 }).collect();
            out.push((format!("{name}.len"), lens));
            leaves(&format!("{name}[]"), elems, out);
        }
        Value::Sum(tags, lanes) => {
            out.push((format!("{name}.tag"), (0..v.len()).map(|i| tags.tag_at(i) as i64).collect()));
            for (i, lane) in lanes.iter().enumerate() { leaves(&format!("{name}|{i}"), lane, out) }
        }
        Value::Unit(_) => {}
        Value::Ref(arena, rows) => {
            // Rows of a shared list: their lengths, and their elements, gathered.
            let Value::List(bounds, elems) = &**arena else { panic!("a reference into a non-list") };
            let ends = bounds.to_vec();
            let (mut lens, mut at) = (Vec::new(), Vec::new());
            for &r in rows.iter() {
                let (s, e) = (if r == 0 { 0 } else { ends[r - 1] }, ends[r]);
                lens.push((e - s) as i64);
                at.extend(s..e);
            }
            out.push((format!("{name}.len"), lens));
            leaves(&format!("{name}[]"), &corgi::arrange::gather(elems, &at), out);
        }
    }
}

/// Exact counts over one leaf column on two sides.
#[derive(Clone, Copy, Debug, Default)]
pub struct LeafStats {
    pub rows_a: usize,
    pub rows_b: usize,
    pub distinct_a: usize,
    pub distinct_b: usize,
    pub distinct_both: usize,
    pub min: i64,
    pub max: i64,
    /// The bits needed for `max - min`: zero when every value is the same.
    pub bits: u32,
    /// Runs of equal adjacent values, in the column's own order, on each side.
    pub runs_a: usize,
    pub runs_b: usize,
}

fn sorted_distinct(xs: &[i64]) -> Vec<i64> {
    let mut s = xs.to_vec();
    s.sort_unstable();
    s.dedup();
    s
}

fn runs(xs: &[i64]) -> usize {
    if xs.is_empty() { 0 } else { 1 + xs.windows(2).filter(|w| w[0] != w[1]).count() }
}

pub fn leaf_stats(a: &[i64], b: &[i64]) -> LeafStats {
    let (sa, sb) = (sorted_distinct(a), sorted_distinct(b));
    // The union of two sorted, distinct lists.
    let (mut i, mut j, mut both) = (0, 0, 0);
    while i < sa.len() || j < sb.len() {
        if j == sb.len() || (i < sa.len() && sa[i] < sb[j]) { i += 1; }
        else if i == sa.len() || sb[j] < sa[i] { j += 1; }
        else { i += 1; j += 1; }
        both += 1;
    }
    let min = sa.first().into_iter().chain(sb.first()).copied().min().unwrap_or(0);
    let max = sa.last().into_iter().chain(sb.last()).copied().max().unwrap_or(0);
    let spread = (max as i128 - min as i128) as u64;
    LeafStats {
        rows_a: a.len(), rows_b: b.len(), distinct_a: sa.len(), distinct_b: sb.len(), distinct_both: both,
        min, max, bits: 64 - spread.leading_zeros(), runs_a: runs(a), runs_b: runs(b),
    }
}

/// Each leaf column of whole rows `a` and `b` (keys, values, times), with its counts.
pub fn row_leaves(a: &corgi::Value, b: &corgi::Value) -> Vec<(String, LeafStats)> {
    let (mut la, mut lb) = (Vec::new(), Vec::new());
    let names = ["key", "val", "time"];
    let fields = |v: &corgi::Value| match v { corgi::Value::Prod(f) if f.len() == 3 => f.clone(), _ => panic!("whole rows are a product of keys, values and times") };
    for (name, f) in names.iter().zip(fields(a)) { leaves(name, &f, &mut la); }
    for (name, f) in names.iter().zip(fields(b)) { leaves(name, &f, &mut lb); }
    assert_eq!(la.len(), lb.len(), "the two sides have different shapes");
    la.iter().zip(&lb).map(|((n, x), (m, y))| { assert_eq!(n, m); (n.clone(), leaf_stats(x, y)) }).collect()
}
