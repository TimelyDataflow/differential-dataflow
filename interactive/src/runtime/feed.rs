//! Fed rows read straight into columns, at the shapes their input declares.
//!
//! A fed row is text: a key, and optionally `val=` and `diff=`. Each value is read by its
//! declared shape directly into column builders, so a fed string goes from the wire to its column
//! as bytes, never as a `Value` per byte. The syntax, by shape:
//!
//! - `int`: an integer, `-7` or `+7`.
//! - `float`: a decimal number, `278.6` or `-1e3`.
//! - a tuple: `tuple(a,b)`, and `tuple()` for unit.
//! - a list: `list(a,b)`.
//! - a sum: `inject(lane,payload)`, the lane counted from zero.
//!
//! A whole key or value may also be written without its wrapper: `1,2,3` for a tuple of
//! integers, and nothing or `_` for unit.

use corgi::{Shape, Field, Heap, Handle, Root, build};

use crate::runtime::container::Updates;
use crate::ir::Diff;

/// A diagnostic column in logical order, independent of frame layout and
/// integer storage. Float bits distinguish signed zeros and NaN payloads.
pub struct Column<'a>(pub Field<'a>);

impl std::fmt::Debug for Column<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let v = self.0;
        let children = |n: usize| (0..n).map(|i| Column(v.child(i).unwrap())).collect::<Vec<_>>();
        match v.shape() {
            Shape::Opaque(_) => unreachable!("data frames have concrete shapes"),
            Shape::Int => write!(f, "Int({:?})", v.ints()),
            Shape::Float => write!(f, "FloatBits({:?})", v.floats().iter().map(|x| x.to_bits()).collect::<Vec<_>>()),
            Shape::Unit => write!(f, "Unit({})", v.len()),
            Shape::Prod(fs) => write!(f, "Prod({:?})", children(fs.len())),
            Shape::List(_) => write!(f, "List({:?}, {:?})", v.ends(), Column(v.child(0).unwrap())),
            Shape::Sum(ss) => write!(f, "Sum({:?}, {:?})", v.tags(), children(ss.len())),
        }
    }
}

/// Render a batch in the spelling accepted by single-row feed commands.
/// The caller can supply scalar epochs and adds request ids and the data prefix.
pub fn render_rows(updates: &Updates, times: Option<&[u64]>) -> Vec<String> {
    render_rows_with(updates, |line, i| {
        if let Some(times) = times { line.push_str(&format!(" time={}", times[i])); }
    })
}

/// Render rows with a caller-supplied timestamp spelling between the value and the diff.
pub fn render_rows_with(updates: &Updates, mut write_time: impl FnMut(&mut String, usize)) -> Vec<String> {
    let mut lines = print(&updates.keys);
    if updates.vals.root().shape() != Shape::Unit {
        for (line, val) in lines.iter_mut().zip(print(&updates.vals)) {
            line.push_str(" val=");
            line.push_str(&val);
        }
    }
    corgi::with_ints!(updates.diffs.reader(), |read| {
        for (i, line) in lines.iter_mut().enumerate() {
            write_time(line, i);
            let diff = read(i);
            if diff != 1 { line.push_str(&format!(" diff={diff}")); }
        }
    });
    lines
}

/// Rows of an input's key and value shapes, read from text into columns.
pub struct FeedDecoder {
    keys: Col,
    vals: Col,
    diffs: Vec<Diff>,
}

impl FeedDecoder {
    pub fn new(key: &Shape, val: &Shape) -> Self {
        FeedDecoder { keys: Col::new(key), vals: Col::new(val), diffs: Vec::new() }
    }

    /// Append one row, `val` absent meaning unit. On an error the decoder may hold part of the
    /// row; the feed it was reading is refused whole.
    pub fn push(&mut self, key: &str, val: Option<&str>, diff: Diff) -> Result<(), String> {
        let val = val.unwrap_or("");
        self.keys.push_top(key.as_bytes()).map_err(|e| format!("key {key:?}: {e}"))?;
        self.vals.push_top(val.as_bytes()).map_err(|e| format!("val {val:?}: {e}"))?;
        self.diffs.push(diff);
        Ok(())
    }

    /// Append one row written as a line of a framed feed: `<key> [val=<v>] [diff=<d>]`. The
    /// enclosing feed supplies its time, so a line names none.
    pub fn push_line(&mut self, line: &str) -> Result<(), String> {
        if self.push_line_with_time(line)?.is_some() {
            return Err("time= already supplied for these rows".into());
        }
        Ok(())
    }

    /// Decode one row and return its optional timestamp token for the command parser.
    pub fn push_line_with_time<'a>(&mut self, line: &'a str) -> Result<Option<&'a str>, String> {
        let mut time = None;
        let mut args = line.split_whitespace();
        let Some(key) = args.next() else {
            return Err("expected `<key> [val=<v>] [diff=<d>]`".into());
        };
        let (mut val, mut diff) = (None, 1);
        for arg in args {
            if let Some(value) = arg.strip_prefix("val=") {
                val = Some(value);
            } else if let Some(value) = arg.strip_prefix("diff=") {
                diff = value.parse().map_err(|_| format!("diff= must be an integer, got {value:?}"))?;
            } else if let Some(t) = arg.strip_prefix("time=") {
                if time.replace(t).is_some() { return Err("time= supplied twice on one row".into()); }
            } else {
                return Err(format!("unrecognized argument {arg:?}"));
            }
        }
        self.push(key, val, diff)?;
        Ok(time)
    }

    pub fn len(&self) -> usize {
        self.diffs.len()
    }

    pub fn is_empty(&self) -> bool {
        self.diffs.is_empty()
    }

    pub fn finish(self) -> Updates {
        Updates { keys: build(|h| self.keys.finish(h)).unwrap(), vals: build(|h| self.vals.finish(h)).unwrap(), diffs: self.diffs.into() }
    }
}

/// A column under construction, one builder per shape.
enum Col {
    Int(Vec<i64>),
    Float(Vec<f64>),
    Unit(usize),
    Prod(Vec<Col>),
    /// Each row's end in the element column, and the elements.
    List(Vec<usize>, Box<Col>),
    /// Each row's lane, and each lane's rows.
    Sum(Vec<usize>, Vec<Col>),
}

impl Col {
    fn new(shape: &Shape) -> Col {
        match shape {
            Shape::Opaque(_) => panic!("cannot feed data at unresolved shape {shape}"),
            Shape::Int => Col::Int(Vec::new()),
            Shape::Float => Col::Float(Vec::new()),
            Shape::Unit => Col::Unit(0),
            Shape::Prod(fields) => Col::Prod(fields.iter().map(Col::new).collect()),
            Shape::List(elem) => Col::List(Vec::new(), Box::new(Col::new(elem))),
            Shape::Sum(lanes) => Col::Sum(Vec::new(), lanes.iter().map(Col::new).collect()),
        }
    }

    fn rows(&self) -> usize {
        match self {
            Col::Int(xs) => xs.len(),
            Col::Float(xs) => xs.len(),
            Col::Unit(n) => *n,
            Col::Prod(fields) => fields.first().map_or(0, Col::rows),
            Col::List(ends, _) => ends.len(),
            Col::Sum(tags, _) => tags.len(),
        }
    }

    /// Append a whole key or value, whose wrapper may be left off: nothing or `_` for unit, and
    /// `1,2,3` for a tuple of integers.
    fn push_top(&mut self, text: &[u8]) -> Result<(), String> {
        match self {
            Col::Unit(n) if text.is_empty() || text == b"_" => {
                *n += 1;
                return Ok(());
            }
            Col::Prod(fields) if text.iter().all(|&b| b.is_ascii_digit() || matches!(b, b',' | b'-' | b'+')) && fields.iter().all(|f| matches!(f, Col::Int(_))) => {
                let parts = text.split(|&b| b == b',');
                if parts.clone().count() != fields.len() {
                    return Err(format!("expected {} comma-separated integers", fields.len()));
                }
                for (field, part) in fields.iter_mut().zip(parts) {
                    let mut at = Cursor { text: part, at: 0 };
                    field.push(&mut at)?;
                    at.done()?;
                }
                return Ok(());
            }
            _ => {}
        }
        let mut at = Cursor { text, at: 0 };
        self.push(&mut at)?;
        at.done()
    }

    /// Append the value at the cursor.
    fn push(&mut self, at: &mut Cursor) -> Result<(), String> {
        match self {
            Col::Int(xs) => xs.push(at.int()?),
            Col::Float(xs) => xs.push(at.float()?),
            Col::Unit(n) => {
                at.expect(b"tuple()")?;
                *n += 1;
            }
            Col::Prod(fields) => {
                at.expect(b"tuple(")?;
                for (i, field) in fields.iter_mut().enumerate() {
                    if i > 0 { at.expect(b",")? }
                    field.push(at)?;
                }
                at.expect(b")")?;
            }
            Col::List(ends, elems) => {
                at.expect(b"list(")?;
                if !at.eat(b")") {
                    loop {
                        elems.push(at)?;
                        if at.eat(b")") { break }
                        at.expect(b",")?;
                    }
                }
                ends.push(elems.rows());
            }
            Col::Sum(tags, lanes) => {
                at.expect(b"inject(")?;
                let start = at.at;
                let lane = at.int()?;
                let Some(lane) = usize::try_from(lane).ok().filter(|&l| l < lanes.len()) else {
                    at.at = start;
                    return Err(at.expected(&format!("a lane below {}", lanes.len())));
                };
                at.expect(b",")?;
                lanes[lane].push(at)?;
                at.expect(b")")?;
                tags.push(lane);
            }
        }
        Ok(())
    }

    fn finish(self, h: &mut Heap) -> Handle {
        match self {
            Col::Int(xs) if xs.iter().all(|&x| x as u64 <= 255) => h.u8(xs.into_iter().map(|x| x as u8).collect()),
            Col::Int(xs) => h.i64(xs),
            Col::Float(xs) => h.f64(xs),
            Col::Unit(n) => h.unit(n),
            Col::Prod(fields) => {
                let fields = fields.into_iter().map(|f| f.finish(h)).collect::<Vec<_>>();
                h.prod(fields)
            }
            Col::List(ends, elems) => {
                let elems = elems.finish(h);
                h.list_from_ends(ends, elems).unwrap()
            }
            Col::Sum(tags, lanes) => {
                let lanes = lanes.into_iter().map(|f| f.finish(h)).collect();
                h.sum_from_tags(tags, lanes).unwrap()
            }
        }
    }
}

/// Print each lane once. Canonical sum payloads occur in tag order.
pub(crate) fn print(v: &Root) -> Vec<String> {
    fn column(v: Field, shape: &Shape) -> Vec<String> {
        let child = |i, s| column(v.child(i).unwrap(), s);
        match shape {
            Shape::Opaque(_) => unreachable!("data frames have concrete shapes"),
            Shape::Int => v.ints().iter().map(ToString::to_string).collect(),
            Shape::Float => v.floats().iter().map(|x| format!("{x:?}")).collect(),
            Shape::Unit => vec!["tuple()".into(); v.len()],
            Shape::Prod(fs) => {
                let mut rows = vec![String::from("tuple("); v.len()];
                for (i, s) in fs.iter().enumerate() {
                    for (row, field) in rows.iter_mut().zip(child(i, s)) {
                        if i > 0 { row.push(','); }
                        row.push_str(&field);
                    }
                }
                for row in &mut rows { row.push(')'); }
                rows
            }
            Shape::List(s) => {
                let elems = child(0, s);
                let mut start = 0;
                v.ends().iter().map(|&end| {
                    let row = format!("list({})", elems[start..end as usize].join(","));
                    start = end as usize;
                    row
                }).collect()
            }
            Shape::Sum(ss) => {
                let mut lanes: Vec<_> = ss.iter().enumerate().map(|(i, s)| child(i, s).into_iter()).collect();
                v.tags().iter().map(|&t| format!("inject({t},{})", lanes[t as usize].next().unwrap())).collect()
            }
        }
    }
    column(v.root(), &v.root().shape())
}

struct Cursor<'a> {
    text: &'a [u8],
    at: usize,
}

impl Cursor<'_> {
    fn eat(&mut self, literal: &[u8]) -> bool {
        let found = self.text[self.at..].starts_with(literal);
        if found { self.at += literal.len() }
        found
    }

    fn expect(&mut self, literal: &[u8]) -> Result<(), String> {
        if self.eat(literal) { Ok(()) } else { Err(self.expected(&format!("`{}`", String::from_utf8_lossy(literal)))) }
    }

    /// The error for finding something other than `what` here.
    fn expected(&self, what: &str) -> String {
        match self.text.get(self.at..).filter(|rest| !rest.is_empty()) {
            Some(rest) => format!("expected {what} at byte {}, found `{}`", self.at, String::from_utf8_lossy(rest)),
            None => format!("expected {what} at the end"),
        }
    }

    /// The bytes from here while `more` holds, consumed.
    fn token(&mut self, more: impl Fn(u8) -> bool) -> &[u8] {
        let start = self.at;
        while self.text.get(self.at).is_some_and(|&b| more(b)) { self.at += 1 }
        &self.text[start..self.at]
    }

    fn int(&mut self) -> Result<i64, String> {
        let start = self.at;
        let sign = usize::from(matches!(self.text.get(self.at), Some(b'-' | b'+')));
        self.at += sign;
        let digits = self.token(|b| b.is_ascii_digit()).len();
        let parsed = (digits > 0).then(|| std::str::from_utf8(&self.text[start..self.at]).ok()?.parse().ok()).flatten();
        parsed.ok_or_else(|| { self.at = start; self.expected("an integer") })
    }

    fn float(&mut self) -> Result<f64, String> {
        let start = self.at;
        let token = self.token(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'+' | b'.'));
        let parsed = std::str::from_utf8(token).ok().and_then(|t| t.parse().ok());
        parsed.ok_or_else(|| { self.at = start; self.expected("a number") })
    }

    fn done(&self) -> Result<(), String> {
        if self.at == self.text.len() { Ok(()) } else { Err(self.expected("the end of the value")) }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn int() -> Shape { Shape::Int }
    fn list(s: Shape) -> Shape { Shape::List(Box::new(s)) }

    /// Each row prints with every wrapper, as text that reads back as the row.
    #[test]
    fn rows_print_as_they_read() {
        let node = Shape::Sum(vec![int(), Shape::Prod(vec![int(), int()]), Shape::Unit]);
        let key = Shape::Prod(vec![int(), list(int()), node]);
        let val = Shape::Prod(vec![Shape::Float, list(list(int()))]);
        let rows = [
            ("tuple(1,list(104,105),inject(0,-7))", "tuple(2.5,list(list(1),list()))"),
            ("tuple(2,list(),inject(1,tuple(300,4)))", "tuple(-1000.0,list())"),
            ("tuple(-3,list(255),inject(2,tuple()))", "tuple(0.0,list(list()))"),
        ];
        let mut decoder = FeedDecoder::new(&key, &val);
        for (k, v) in rows { decoder.push(k, Some(v), 1).unwrap() }
        let columns = decoder.finish();
        assert_eq!((columns.keys.root().shape(), columns.vals.root().shape()), (key, val));
        assert_eq!(columns.rows(), rows.map(|(k, v)| (k.to_string(), v.to_string(), 1)));
    }

    #[test]
    fn rendered_rows_round_trip_at_their_shapes() {
        let cases = [
            (Shape::Int, Shape::Unit, vec![("-7", None, 1), ("42", None, -1)]),
            (Shape::Float, Shape::Float, vec![("-2.75", Some("0.125"), 1), ("3.5", Some("-10.25"), -2)]),
            (Shape::Unit, Shape::Unit, vec![("tuple()", None, 1)]),
            (Shape::Prod(vec![Shape::Int, Shape::Prod(vec![Shape::Float, Shape::Unit])]), Shape::Unit,
                vec![("tuple(4,tuple(-1.5,tuple()))", None, 1)]),
            (list(Shape::Int), list(list(Shape::Int)),
                vec![("list()", Some("list(list(),list(1,-2))"), 1), ("list(3)", Some("list()"), -1)]),
            (Shape::Sum(vec![Shape::Unit, Shape::Int]), Shape::Sum(vec![Shape::Float, Shape::Unit]),
                vec![("inject(0,tuple())", Some("inject(1,tuple())"), 1), ("inject(1,-3)", Some("inject(0,-0.75)"), -1)]),
            (Shape::Prod(vec![Shape::Int, list(Shape::Sum(vec![Shape::Unit, Shape::Prod(vec![Shape::Int, Shape::Float])]))]),
                Shape::Unit, vec![("tuple(9,list(inject(0,tuple()),inject(1,tuple(-4,2.25))))", None, 1)]),
        ];
        for (key, val, rows) in cases {
            let mut source = FeedDecoder::new(&key, &val);
            for (k, v, d) in &rows { source.push(k, *v, *d).unwrap(); }
            let columns = source.finish();
            let mut read = FeedDecoder::new(&key, &val);
            for line in render_rows(&columns, None) {
                assert!(!line.contains("time="));
                read.push_line(&line).unwrap();
            }
            let read = read.finish();
            assert_eq!((read.keys, read.vals, read.diffs), (columns.keys, columns.vals, columns.diffs));
        }
    }

    /// A narrowed integer leaf (bytes) prints as the integers it holds, as a wide one does.
    #[test]
    fn byte_leaves_print_as_integers() {
        let bytes = build(|h| h.u8(vec![0, 7, 255])).unwrap();
        assert_eq!(print(&bytes), ["0", "7", "255"]);
        let pair = build(|h| {
            let x = h.u8(vec![0, 7, 255]);
            let y = h.f64(vec![0.5, -2.0, 1e300]);
            h.prod([x, y])
        }).unwrap();
        assert_eq!(print(&pair)[1], "tuple(7,-2.0)");
    }

    #[test]
    fn printed_nonfinite_floats_are_feed_values() {
        let mut source = FeedDecoder::new(&Shape::Float, &Shape::Unit);
        for key in ["NaN", "inf", "-inf"] { source.push(key, None, 1).unwrap(); }
        let columns = source.finish();
        let mut read = FeedDecoder::new(&Shape::Float, &Shape::Unit);
        for line in render_rows(&columns, None) { read.push_line(&line).unwrap(); }
        let read = read.finish();
        let floats = read.keys.root().floats();
        assert!(floats[0].is_nan());
        assert_eq!(floats[1..], [f64::INFINITY, f64::NEG_INFINITY]);
    }

    /// An integer may carry a `+` sign, as Rust's integers read: `+1,-2` is `1,-2`.
    #[test]
    fn integers_may_carry_a_plus_sign() {
        let pair = Shape::Prod(vec![int(), int()]);
        let read = |row: &str| {
            let mut decoder = FeedDecoder::new(&pair, &Shape::Unit);
            decoder.push(row, None, 1).unwrap();
            decoder.finish().keys
        };
        assert_eq!(read("+1,-2"), read("1,-2"));
        assert_eq!(read("tuple(+1,+0)"), read("1,0"));
    }

    /// The compact forms read as their wrapped ones do.
    #[test]
    fn wrappers_may_be_left_off() {
        let pair = Shape::Prod(vec![int(), int()]);
        let mut compact = FeedDecoder::new(&pair, &Shape::Unit);
        compact.push("1,-2", None, 1).unwrap();
        compact.push("3,4", Some("_"), 1).unwrap();
        let mut wrapped = FeedDecoder::new(&pair, &Shape::Unit);
        wrapped.push("tuple(1,-2)", Some("tuple()"), 1).unwrap();
        wrapped.push("tuple(3,4)", Some(""), 1).unwrap();
        let (compact, wrapped) = (compact.finish(), wrapped.finish());
        assert_eq!((compact.keys, compact.vals), (wrapped.keys, wrapped.vals));
    }

    /// Text that is not a value of the shape is an error that says where.
    #[test]
    fn a_misfit_is_an_error() {
        let key = Shape::Prod(vec![int(), list(int())]);
        let sum = Shape::Sum(vec![int(), Shape::Unit]);
        let refused = |shape: &Shape, text: &str| FeedDecoder::new(shape, &Shape::Unit).push(text, None, 1).unwrap_err();
        assert_eq!(refused(&key, "tuple(4,list(5,inject(0,6)))"), r#"key "tuple(4,list(5,inject(0,6)))": expected an integer at byte 15, found `inject(0,6)))`"#);
        assert_eq!(refused(&key, "4,5"), r#"key "4,5": expected `tuple(` at byte 0, found `4,5`"#);
        assert_eq!(refused(&key, "tuple(4,list())x"), r#"key "tuple(4,list())x": expected the end of the value at byte 15, found `x`"#);
        assert_eq!(refused(&sum, "inject(2,tuple())"), r#"key "inject(2,tuple())": expected a lane below 2 at byte 7, found `2,tuple())`"#);
        assert_eq!(refused(&Shape::Prod(vec![int(), int()]), "1,2,3"), r#"key "1,2,3": expected 2 comma-separated integers"#);
        assert_eq!(refused(&int(), "tuple(1"), r#"key "tuple(1": expected an integer at byte 0, found `tuple(1`"#);
    }

    /// An empty list has its declared element shape, also in a part of the feed with no elements.
    #[test]
    fn empty_lists_have_the_declared_element_shape() {
        let key = Shape::Prod(vec![list(Shape::Prod(vec![int(), int()])), list(int())]);
        let mut decoder = FeedDecoder::new(&key, &Shape::Unit);
        decoder.push("tuple(list(),list(1))", None, 1).unwrap();
        decoder.push("tuple(list(),list())", None, -1).unwrap();
        let columns = decoder.finish();
        assert_eq!(columns.keys.root().shape(), key);
        assert_eq!(columns.select(&[1]).keys.root().shape(), key);
        assert_eq!(columns.diffs.ints().as_ref(), &[1, -1]);
    }
}
