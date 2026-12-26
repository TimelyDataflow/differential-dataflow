//! DDIR in a web page: the in-process `Server` on one worker, behind a few exported functions.
//!
//! Text goes in and text comes out. `load` installs a program at a root time width. `run` feeds
//! it a log of timed rows, closes every time up to a horizon, and returns the timed changes to
//! each output. A panic stops the module, so the page makes a new instance for each program.

use std::cell::RefCell;
use std::collections::BTreeMap;

use interactive::runtime::container::Updates;
use interactive::runtime::feed::render_rows_with;
use interactive::scope_ir::{InputId, Program, RowShape, Source};
use interactive::server::{host_point, output_name, Server};
use timely::communication::allocator::thread::Thread;
use timely::communication::Allocator;
use timely::progress::Antichain;
use timely::worker::Worker;
use timely::WorkerConfig;

const NAME: &str = "page";

struct Host { worker: Worker, server: Server, inputs: Vec<InputId>, outputs: Vec<String>, width: usize }

thread_local! {
    static HOST: RefCell<Option<Host>> = const { RefCell::new(None) };
    static REPLY: RefCell<String> = const { RefCell::new(String::new()) };
}

fn numbers(text: &str) -> Result<Vec<u64>, String> {
    text.split(',').map(|n| n.parse().map_err(|_| format!("{n:?} is not a time"))).collect()
}

impl Host {
    /// Install `text` at root width `width`.
    fn load(text: &str, width: usize) -> Result<Self, String> {
        let program: Program = interactive::lower::lower_tree_at_width(interactive::parse::pipe::parse(text), [], width)?;
        let mut worker = Worker::new(WorkerConfig::default(), Allocator::Thread(Thread::default()), None);
        let mut server = Server::new();
        server.set_export_taps(true);
        server.install(&mut worker, NAME, &program)?;
        let info = server.program_info().into_iter().find(|p| p.name == NAME).ok_or("not installed")?;
        let outputs = program.root.exports.iter().map(|e| e.name.clone()).collect();
        Ok(Host { worker, server, inputs: info.inputs, outputs, width })
    }

    /// The program's inputs and outputs, one per line, `<input|output>\t<name>\t<key shape>\t<value shape>`.
    fn describe(&self, text: &str) -> String {
        let mut reply = String::new();
        let program = interactive::lower::lower_tree_at_width(interactive::parse::pipe::parse(text), [], self.width).expect("it installed");
        for import in &program.root.imports {
            if let (Source::Input(id), Some(row)) = (&import.from, &import.shape) {
                // An input whose rows are not pairs is fed each row as the key, with no value.
                let (key, val) = match row { RowShape::Prod(kv) if kv.len() == 2 => (&kv[0], &kv[1]), row => (row, &RowShape::Unit) };
                let label = match id { InputId::Number(n) => n.to_string(), InputId::Name(name) => name.to_string() };
                reply.push_str(&format!("input\t{label}\t{key}\t{val}\n"));
            }
        }
        for output in &self.outputs {
            if let Some((key, val)) = self.server.trace_shape(&output_name(NAME, output)) { reply.push_str(&format!("output\t{output}\t{key}\t{val}\n")); }
        }
        reply
    }

    /// The first line of `text` is the horizon, one coordinate per dimension, and each other line
    /// one update, `<input>\t<time>\t<row>`. The reply holds one change per line, `<output>\t<row>`.
    fn run(&mut self, text: &str) -> Result<String, String> {
        let mut lines = text.lines();
        let horizon = numbers(lines.next().ok_or("no horizon")?)?;
        if horizon.len() != self.width { return Err(format!("the horizon needs {} coordinates", self.width)); }
        let mut feeds: BTreeMap<(InputId, Vec<u64>), String> = BTreeMap::new();
        for line in lines {
            let mut parts = line.splitn(3, '\t');
            let (Some(input), Some(time), Some(row)) = (parts.next(), parts.next(), parts.next()) else { return Err(format!("not an update: {line:?}")) };
            let rows = feeds.entry((InputId::from(input), numbers(time)?)).or_default();
            rows.push_str(row);
            rows.push('\n');
        }
        for ((input, time), rows) in &feeds { self.server.feed_at(NAME, input, rows, &host_point(time.iter().copied())?)?; }
        // What can still change after the horizon: times past it in at least one coordinate.
        let mut frontier = Antichain::new();
        for i in 0..self.width {
            let mut point = vec![0; self.width];
            point[i] = horizon[i] + 1;
            frontier.insert(host_point(point)?);
        }
        for input in &self.inputs { self.server.seal(NAME, input, &frontier)?; }
        self.server.spin(&mut self.worker);
        let mut reply = String::new();
        for output in &self.outputs {
            for c in self.server.take_changes(&output_name(NAME, output)) {
                let lanes = c.times.to_lanes();
                let rows = render_rows_with(&Updates { keys: c.keys, vals: c.vals, diffs: c.diffs }, |line, i| {
                    let time: Vec<_> = (0..self.width).map(|l| lanes.get(l).map_or(0, |lane| lane[i]).to_string()).collect();
                    line.push_str(&format!(" time={}", time.join(",")));
                });
                for row in rows { reply.push_str(&format!("{output}\t{row}\n")); }
            }
        }
        Ok(reply)
    }
}

/// Space for the page to write `len` bytes of text, which the next call takes back.
#[no_mangle]
pub extern "C" fn space(len: usize) -> *mut u8 { Box::into_raw(vec![0u8; len].into_boxed_slice()) as *mut u8 }

/// # Safety
/// `ptr` and `len` must come from one call to `space`, and be used once.
unsafe fn text(ptr: *mut u8, len: usize) -> String {
    let bytes = unsafe { Box::from_raw(std::ptr::slice_from_raw_parts_mut(ptr, len)) };
    String::from_utf8_lossy(&bytes).into_owned()
}

/// A panic stops the module; leave its message where the page can still read it.
fn keep_panics() { std::panic::set_hook(Box::new(|info| REPLY.with(|r| *r.borrow_mut() = info.to_string()))); }

/// Keep the reply for `reply` and `reply_len`; 0 for success and 1 for an error message.
fn answer(result: Result<String, String>) -> u32 {
    let (code, body) = match result { Ok(b) => (0, b), Err(b) => (1, b) };
    REPLY.with(|r| *r.borrow_mut() = body);
    code
}

/// Only parse, to find which statement of a program is malformed.
/// # Safety
/// See `text`.
#[no_mangle]
pub unsafe extern "C" fn parse(ptr: *mut u8, len: usize) -> u32 {
    let program = unsafe { text(ptr, len) };
    keep_panics();
    interactive::parse::pipe::parse(&program);
    answer(Ok(String::new()))
}

/// # Safety
/// See `text`.
#[no_mangle]
pub unsafe extern "C" fn load(ptr: *mut u8, len: usize, width: usize) -> u32 {
    let program = unsafe { text(ptr, len) };
    keep_panics();
    answer(Host::load(&program, width).map(|host| {
        let about = host.describe(&program);
        HOST.with(|h| *h.borrow_mut() = Some(host));
        about
    }))
}

/// # Safety
/// See `text`.
#[no_mangle]
pub unsafe extern "C" fn run(ptr: *mut u8, len: usize) -> u32 {
    let log = unsafe { text(ptr, len) };
    answer(HOST.with(|h| h.borrow_mut().as_mut().ok_or("no program loaded".to_string())?.run(&log)))
}

#[no_mangle]
pub extern "C" fn reply() -> *const u8 { REPLY.with(|r| r.borrow().as_ptr()) }
#[no_mangle]
pub extern "C" fn reply_len() -> usize { REPLY.with(|r| r.borrow().len()) }
