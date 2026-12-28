//! DDIR in a web page: the in-process `Server` on one worker, behind a few exported functions.
//!
//! `load` installs a program at a root time width, beside those already there.
//! `run` feeds them a log of timed rows, closes every time up to a horizon, and returns the timed changes to each output as text.
//! `run_frames` does the same with a directory of binary frames.
//! `finish` then ends the inputs and returns what still changes.
//! A panic stops the module, so the page makes a new instance for each run.

use std::cell::RefCell;
use std::collections::BTreeMap;

use interactive::runtime::container::Updates;
use interactive::runtime::feed::render_rows_with;
use interactive::scope_ir::{InputId, Program, Source};
use interactive::server::{host_point, output_name, HostTime, Server};
use timely::communication::allocator::thread::Thread;
use timely::communication::Allocator;
use timely::progress::Antichain;
use timely::worker::Worker;
use timely::WorkerConfig;

struct Host {
    worker: Worker,
    server: Server,
    width: usize,
    // Keep the payloads behind the last directory alive until the next run or finish.
    frames: Vec<Vec<u8>>,
}

thread_local! {
    static HOST: RefCell<Option<Host>> = const { RefCell::new(None) };
    static REPLY: RefCell<String> = const { RefCell::new(String::new()) };
}

fn numbers(text: &str) -> Result<Vec<u64>, String> {
    text.split(',').map(|n| n.parse().map_err(|_| format!("{n:?} is not a time"))).collect()
}

impl Host {
    fn new(width: usize) -> Self {
        let worker = Worker::new(WorkerConfig::default(), Allocator::Thread(Thread::default()), None);
        let mut server = Server::new();
        server.set_export_taps(true);
        Host { worker, server, width, frames: Vec::new() }
    }

    /// Install a program. The first line of `text` is its name and then its bindings,
    /// `<label>=<trace>`, all separated by tabs, and the rest is the program. The reply lists the
    /// inputs to feed and the outputs, one per line, `<input|output>\t<name>\t<key shape>\t<value shape>`.
    fn load(&mut self, text: &str) -> Result<String, String> {
        let (header, text) = text.split_once('\n').ok_or("no program")?;
        let mut header = header.split('\t');
        let name = header.next().ok_or("no name")?;
        let bindings: Vec<_> = header.filter_map(|b| b.split_once('=')).collect();
        let program: Program = interactive::lower::lower_tree_at_width(interactive::parse::pipe::parse(text), bindings, self.width)?;
        self.server.install(&mut self.worker, name, &program)?;
        let mut reply = String::new();
        for import in &program.root.imports {
            if let (Source::Input(id), Some(row)) = (&import.from, &import.shape) {
                let (key, val) = interactive::shapes::columns(row);
                let label = match id { InputId::Number(n) => n.to_string(), InputId::Name(s) => s.to_string() };
                reply.push_str(&format!("input\t{label}\t{key}\t{val}\n"));
            }
        }
        for export in &program.root.exports {
            let (key, val) = self.server.trace_shape(&output_name(name, &export.name)).ok_or("not installed")?;
            reply.push_str(&format!("output\t{}\t{key}\t{val}\n", export.name));
        }
        Ok(reply)
    }

    /// The first line of `text` is the horizon, one coordinate per dimension, and each other line
    /// one update, `<program>\t<input>\t<time>\t<row>`.
    fn run(&mut self, text: &str, binary: bool) -> Result<String, String> {
        self.frames.clear();
        if binary && self.width as u64 > interactive::runtime::frame::MAX_LANES {
            return Err("too many time lanes for a binary frame".into());
        }
        let mut lines = text.lines();
        let frontier = self.after(lines.next().ok_or("no horizon")?)?;
        let mut feeds: BTreeMap<(&str, InputId, Vec<u64>), String> = BTreeMap::new();
        for line in lines {
            let mut parts = line.splitn(4, '\t');
            let (Some(name), Some(input), Some(time), Some(row)) = (parts.next(), parts.next(), parts.next(), parts.next()) else { return Err(format!("not an update: {line:?}")) };
            let rows = feeds.entry((name, InputId::from(input), numbers(time)?)).or_default();
            rows.push_str(row);
            rows.push('\n');
        }
        for ((name, input, time), rows) in &feeds { self.server.feed_at(name, input, rows, &host_point(time.iter().copied())?)?; }
        self.seal(&frontier)?;
        self.server.spin(&mut self.worker);
        self.changes(binary)
    }

    /// End the inputs, and run on to the horizon in `text`, or until nothing is left to do. The
    /// first line of the reply names the programs that are not done, separated by tabs, and the
    /// rest is as for `run`.
    fn finish(&mut self, text: &str) -> Result<String, String> {
        self.frames.clear();
        let frontier = self.after(text)?;
        self.seal(&Antichain::new())?;
        let mut busy = Vec::new();
        for p in self.server.program_info() {
            for output in &p.exports { self.server.wait_for_frontier(&mut self.worker, output, &frontier)?; }
            for output in &p.exports { if !self.server.finished(output)? { busy.push(p.name.clone()); break; } }
        }
        Ok(format!("{}\n{}", busy.join("\t"), self.changes(false)?))
    }

    /// What can still change after a horizon: times past it in at least one coordinate.
    fn after(&self, horizon: &str) -> Result<Antichain<HostTime>, String> {
        let horizon = numbers(horizon)?;
        if horizon.len() != self.width { return Err(format!("the horizon needs {} coordinates", self.width)); }
        let mut frontier = Antichain::new();
        for i in 0..self.width {
            let mut point = vec![0; self.width];
            point[i] = horizon[i] + 1;
            frontier.insert(host_point(point)?);
        }
        Ok(frontier)
    }

    fn seal(&mut self, frontier: &Antichain<HostTime>) -> Result<(), String> {
        for p in self.server.program_info() { for input in &p.inputs { self.server.seal(&p.name, input, frontier)?; } }
        Ok(())
    }

    /// The changes to every output since the last call.
    /// Text has one change per line, `<program>\t<output>\t<row>`.
    /// Binary has one directory entry per chunk, `<program>::<output>\t<address>\t<bytes>`.
    fn changes(&mut self, binary: bool) -> Result<String, String> {
        let programs = self.server.program_info();
        let mut reply = String::new();
        for (name, output) in programs.iter().flat_map(|p| p.exports.iter().map(move |e| (&p.name, e))) {
            for c in self.server.take_changes(output) {
                let lanes = c.times.to_lanes();
                let updates = Updates { keys: c.keys, vals: c.vals, diffs: c.diffs };
                if binary {
                    let bytes = interactive::runtime::frame::encode_at_width(&updates, &lanes, self.width);
                    reply.push_str(&format!("{output}\t{}\t{}\n", bytes.as_ptr() as usize, bytes.len()));
                    self.frames.push(bytes);
                    continue;
                }
                let rows = render_rows_with(&updates, |line, i| {
                    let time: Vec<_> = (0..self.width).map(|l| lanes.get(l).map_or(0, |lane| lane[i]).to_string()).collect();
                    line.push_str(&format!(" time={}", time.join(",")));
                });
                for row in rows { reply.push_str(&format!("{name}\t{}\t{row}\n", output.rsplit("::").next().unwrap())); }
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

/// The name that some text starts with, as DDIR keeps it, or nothing; then a line break, and the
/// rest of the text. The page has no rule of its own: a browser's Unicode may be older than DDIR's.
/// # Safety
/// See `text`.
#[no_mangle]
pub unsafe extern "C" fn name(ptr: *mut u8, len: usize) -> u32 {
    let text = unsafe { text(ptr, len) };
    let (name, rest) = interactive::names::ident(&text).unwrap_or(("".into(), &text));
    answer(Ok(format!("{name}\n{rest}")))
}

/// # Safety
/// See `text`.
#[no_mangle]
pub unsafe extern "C" fn load(ptr: *mut u8, len: usize, width: usize) -> u32 {
    let program = unsafe { text(ptr, len) };
    keep_panics();
    answer(HOST.with(|h| h.borrow_mut().get_or_insert_with(|| Host::new(width)).load(&program)))
}

/// Release the server's read handle for one output after installing its readers.
/// # Safety
/// See `text`.
#[no_mangle]
pub unsafe extern "C" fn release(ptr: *mut u8, len: usize) -> u32 {
    let name = unsafe { text(ptr, len) };
    answer(HOST.with(|h| {
        h.borrow_mut().as_mut().ok_or("no program loaded")?.server.trim(&name, None)?;
        Ok(String::new())
    }))
}

/// # Safety
/// See `text`.
#[no_mangle]
pub unsafe extern "C" fn run(ptr: *mut u8, len: usize) -> u32 {
    let log = unsafe { text(ptr, len) };
    answer(HOST.with(|h| h.borrow_mut().as_mut().ok_or("no program loaded".to_string())?.run(&log, false)))
}

/// Run the log and return a directory of binary frames in Wasm memory.
/// # Safety
/// See `text`.
#[no_mangle]
pub unsafe extern "C" fn run_frames(ptr: *mut u8, len: usize) -> u32 {
    let log = unsafe { text(ptr, len) };
    answer(HOST.with(|h| h.borrow_mut().as_mut().ok_or("no program loaded")?.run(&log, true)))
}

/// # Safety
/// See `text`.
#[no_mangle]
pub unsafe extern "C" fn finish(ptr: *mut u8, len: usize) -> u32 {
    let horizon = unsafe { text(ptr, len) };
    answer(HOST.with(|h| h.borrow_mut().as_mut().ok_or("no program loaded".to_string())?.finish(&horizon)))
}

#[no_mangle]
pub extern "C" fn reply() -> *const u8 { REPLY.with(|r| r.borrow().as_ptr()) }
#[no_mangle]
pub extern "C" fn reply_len() -> usize { REPLY.with(|r| r.borrow().len()) }
