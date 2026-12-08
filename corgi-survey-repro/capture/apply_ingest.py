"""Step timers for ingest (measurement only), on a `git archive` of DDIR:
`apply_ingest.py <tree> head|onecall|1993629c` (`onecall`: ingest reads out with one `read_all`, which drops the heap, so `drop heap` is in `readout` there). Patches `CorgiChunk::from_columns` and the chunker's
`flush` (and what they call) in `interactive/src/runtime/chunk.rs`. Each ingest call prints one
tab-separated line to stderr: `INGEST <unix ns at start> <flush|cols> <rows in> <rows out>
<step>=<ns> ...`. A call made inside another (1993629c's flush calls `from_columns`) is part of
the outer call. Calls with no rows are not timed."""
import sys
tree, arm = sys.argv[1], sys.argv[2]
f = tree + '/interactive/src/runtime/chunk.rs'
s = open(f).read()

def rep(old, new):
    global s
    assert s.count(old) == 1, old
    s = s.replace(old, new)

TIMER = '''
/// Measurement only: ingest's steps, one stderr line a call.
pub(crate) mod ingest_timer {
    use std::cell::RefCell;
    use std::time::{Instant, SystemTime, UNIX_EPOCH};
    struct State { depth: usize, kind: &'static str, rows: usize, start: u128, last: Instant, steps: Vec<(&'static str, u128)> }
    thread_local! {
        static S: RefCell<State> = RefCell::new(State { depth: 0, kind: "", rows: 0, start: 0, last: Instant::now(), steps: Vec::new() });
    }
    pub(crate) fn start(kind: &'static str, rows: usize) {
        S.with(|s| {
            let mut s = s.borrow_mut();
            s.depth += 1;
            if s.depth > 1 { return; }
            s.kind = kind;
            s.rows = rows;
            s.steps.clear();
            s.start = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
            s.last = Instant::now();
        });
    }
    pub(crate) fn mark(step: &'static str) {
        S.with(|s| {
            let mut s = s.borrow_mut();
            if s.depth == 0 { return; }
            let t = s.last.elapsed().as_nanos();
            s.last = Instant::now();
            match s.steps.iter_mut().find(|e| e.0 == step) { Some(e) => e.1 += t, None => s.steps.push((step, t)) }
        });
    }
    pub(crate) fn finish(out: usize) {
        S.with(|s| {
            let mut s = s.borrow_mut();
            if s.depth == 0 { return; }
            s.depth -= 1;
            if s.depth > 0 { return; }
            let steps: Vec<String> = s.steps.iter().map(|(k, t)| format!("{k}={t}")).collect();
            eprintln!("INGEST\\t{}\\t{}\\t{}\\t{}\\t{}", s.start, s.kind, s.rows, out, steps.join("\\t"));
        });
    }
}

#[cfg(test)]
mod test {'''
rep("\n#[cfg(test)]\nmod test {", TIMER)
T = "ingest_timer"
if arm == 'onecall':
    # The one-readout layout (`ingest` takes the heap by value and reads out with `read_all`):
    # turn it into the head's text for the anchors below, then back after.
    s = s.replace("ingest(h, k, v, t, d)", "ingest(&mut h, k, v, t, d)").replace("ingest(h, keys, vals, times, diffs)", "ingest(&mut h, keys, vals, times, diffs)")
    s = s.replace("heap::hold_wide(&mut h, vals)", "heap::hold_wide(h, vals)").replace("heap::consolidate(&mut h, &diffs", "heap::consolidate(h, &diffs")
    rep("    // The heap made every column read out (the route's gather, the sums): no input to share.\n    CorgiChunk::read_all(h, &CValue::Unit(0), vec![(out, sums)]).pop().unwrap()\n}", "    CorgiChunk::read(h, out, sums)\n}")
if arm in ('head', 'onecall'):
    rep('''        } else {
            let mut h = Heap::new();
            let (k, v, t) = (heap::view(&mut h, &keys), heap::view(&mut h, &vals), times.view(&mut h));
            let d = h.leaf(R::lane(&diffs));
            ingest(&mut h, k, v, t, d)
        };
''', f'''        }} else {{
            {T}::start("cols", times.len());
            let mut h = Heap::new();
            let (k, v, t) = (heap::view(&mut h, &keys), heap::view(&mut h, &vals), times.view(&mut h));
            let d = h.leaf(R::lane(&diffs));
            {T}::mark("view");
            ingest(&mut h, k, v, t, d)
        }};
        {T}::mark("drop heap");
        {T}::finish(chunk.len_());
''')
    rep('''    let vals = heap::hold_wide(h, vals);
    let rows = h.prod([keys, vals, times]);
    let n = h.rows(&rows);
    let (perm, starts) = h.sort_rows(&rows, Ends::Affine(Affine::stride(n, 1)));
    let (at, sums) = heap::consolidate(h, &diffs, &perm, &starts);
''', f'''    let vals = heap::hold_wide(h, vals);
    {T}::mark("hold_wide");
    let rows = h.prod([keys, vals, times]);
    let n = h.rows(&rows);
    let (perm, starts) = h.sort_rows(&rows, Ends::Affine(Affine::stride(n, 1)));
    {T}::mark("sort");
    let (at, sums) = heap::consolidate(h, &diffs, &perm, &starts);
    {T}::mark("consolidate");
''')
    rep('''    h.release(at);
    CorgiChunk::read(h, out, sums)
}''', f'''    h.release(at);
    let chunk = CorgiChunk::read(h, out, sums);
    {T}::mark("readout");
    chunk
}}''')
    rep('''        if self.rows == 0 {
            return;
        }
        // Every block is from one scope, and has its width.''', f'''        if self.rows == 0 {{
            return;
        }}
        {T}::start("flush", self.rows);
        // Every block is from one scope, and has its width.''')
    rep('''            let times: Vec<V> = self.t_blocks.iter().map(|b| b.view(&mut h)).collect();
            let keys = heap::concat(&mut h, &keys.iter().collect::<Vec<_>>());
            let keys = heap::present_key(&mut h, keys);
            let vals = heap::concat(&mut h, &vals.iter().collect::<Vec<_>>());
            let times = heap::concat(&mut h, &times.iter().collect::<Vec<_>>());
            let diffs = h.leaf(R::lane(&self.diffs));
            ingest(&mut h, keys, vals, times, diffs)
        };
''', f'''            let times: Vec<V> = self.t_blocks.iter().map(|b| b.view(&mut h)).collect();
            {T}::mark("view");
            let keys = heap::concat(&mut h, &keys.iter().collect::<Vec<_>>());
            {T}::mark("concat");
            let keys = heap::present_key(&mut h, keys);
            {T}::mark("present_key");
            let vals = heap::concat(&mut h, &vals.iter().collect::<Vec<_>>());
            let times = heap::concat(&mut h, &times.iter().collect::<Vec<_>>());
            {T}::mark("concat");
            let diffs = h.leaf(R::lane(&self.diffs));
            {T}::mark("view");
            ingest(&mut h, keys, vals, times, diffs)
        }};
        {T}::mark("drop heap");
        {T}::finish(chunk.len_());
''')
else:
    rep('''        let vals = hold_wide(vals);
        let chunk = if times.is_empty() {
            Self::from_parts(keys, vals, times, R::column(diffs))
        } else {
            sort_consolidate(keys, vals, times, diffs)
        };
''', f'''        if !times.is_empty() {{ {T}::start("cols", times.len()); }}
        let vals = hold_wide(vals);
        {T}::mark("hold_wide");
        let chunk = if times.is_empty() {{
            Self::from_parts(keys, vals, times, R::column(diffs))
        }} else {{
            sort_consolidate(keys, vals, times, diffs)
        }};
        {T}::finish(chunk.len_());
''')
    rep('''    let mut fields = vec![keys.clone(), vals.clone()];
    fields.extend(time_words(&times));
    let sortable = CValue::Prod(fields);
    let (perm, labels) = sort_blocks(&[], &sortable);
    drop(sortable);
    let (keep, sums) = consolidate_runs(&perm, &labels, &diffs);
''', f'''    let mut fields = vec![keys.clone(), vals.clone()];
    fields.extend(time_words(&times));
    let sortable = CValue::Prod(fields);
    {T}::mark("time_words");
    let (perm, labels) = sort_blocks(&[], &sortable);
    {T}::mark("sort");
    drop(sortable);
    let (keep, sums) = consolidate_runs(&perm, &labels, &diffs);
    {T}::mark("consolidate");
''')
    rep('''    CorgiChunk::from_rows(gather(&rows, &keep), R::column(sums))
}''', f'''    let chunk = CorgiChunk::from_rows(gather(&rows, &keep), R::column(sums));
    {T}::mark("readout");
    chunk
}}''')
    rep('''        if self.rows == 0 {
            return;
        }
        let keys = present_key(concat_blocks(&self.k_blocks));
        let vals = concat_blocks(&self.v_blocks);
''', f'''        if self.rows == 0 {{
            return;
        }}
        {T}::start("flush", self.rows);
        let keys = concat_blocks(&self.k_blocks);
        {T}::mark("concat");
        let keys = present_key(keys);
        {T}::mark("present_key");
        let vals = concat_blocks(&self.v_blocks);
''')
    rep('''        let times = ColTimes::from_value(concat_blocks(&self.t_blocks.iter().map(ColTimes::value).collect::<Vec<_>>()), self.rows);
''', f'''        let times = ColTimes::from_value(concat_blocks(&self.t_blocks.iter().map(ColTimes::value).collect::<Vec<_>>()), self.rows);
        {T}::mark("concat");
''')
    rep('''        let chunk = CorgiChunk::from_columns(keys, vals, times, diffs);
        if chunk.len_() > 0 {''', f'''        let chunk = CorgiChunk::from_columns(keys, vals, times, diffs);
        {T}::finish(chunk.len_());
        if chunk.len_() > 0 {{''')
if arm == 'onecall':
    s = s.replace("ingest(&mut h, k, v, t, d)", "ingest(h, k, v, t, d)").replace("ingest(&mut h, keys, vals, times, diffs)", "ingest(h, keys, vals, times, diffs)")
    s = s.replace("heap::hold_wide(h, vals)", "heap::hold_wide(&mut h, vals)").replace("heap::consolidate(h, &diffs", "heap::consolidate(&mut h, &diffs")
    rep("    let chunk = CorgiChunk::read(h, out, sums);\n", "    let chunk = CorgiChunk::read_all(h, &CValue::Unit(0), vec![(out, sums)]).pop().unwrap();\n")
open(f, 'w').write(s)
print("ingest timers applied", arm)
