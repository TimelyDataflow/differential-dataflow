//! Command and response shapes for the line-oriented protocol.
//!
//! Each request line is `<reqid> <cmd> [args...]`.
//! Each response line starts with the same `<reqid>` followed by one of:
//!   - `ok [body...]` — terminal success line
//!   - `err [body...]` — terminal error line
//!   - `data <fields...>` — one streamed body line (peek/tail rows by default)
//!   - `end` — terminator of a `tail` stream, once it is stopped
//!
//! Multi-line bodies use two-phase framing: `load ... begin` accepts literal
//! DDIR through `end-load`, while `feed <prog> <in> time=T begin` accepts row updates
//! through `end-feed` and becomes one non-interleavable server command.
//!
//! `feed <prog> <in> frame <nbytes>` is followed by exactly `nbytes` bytes: the
//! updates as columns, in the binary frame format `peek … as corgi` answers with
//! (`interactive::runtime::frame`). A frame carries a time per row, as in `tail … as corgi`.
//! Use `time=now` for a frame with no time lane. On WebSocket the header line and its bytes are one binary message.
//!
//! `open` starts a group of commands and `shut` ends it. The commands between, each a `feed`,
//! `seal`, `trim` or `spin`, reach the workers as one request and run back to back, with one
//! answer on the reqid of the `open`. A group holding a malformed or other command is refused
//! whole at its `shut`, and none of it reaches the workers.

use std::any::{type_name_of_val, Any};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::sync::mpsc::Sender;

use crate::ControlEvent;

use interactive::runtime::container::Updates;
use interactive::runtime::feed::FeedDecoder;
use interactive::ir::Diff;
use interactive::names::canonical;
use interactive::scope_ir::Source;
use interactive::server::{Command as ServerCommand, host_point, host_time, parse_point, parse_width, FeedTimes, HostTime, InputId, ColumnShapes};

use timely::progress::Antichain;

pub type ReqId = String;

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum ReadFormat { Rows, Columns, Corgi }

/// One client session's outbound stream. Cloned into each `Request` so
/// dispatch can route responses back to the originating client (and so
/// long-lived subscriptions like `tail` capture the right sender).
pub type RespSender = Sender<Out>;

/// One message to a client: a protocol line, or a binary frame.
pub enum Out {
    /// A text line, newline included.
    Line(String),
    /// A binary frame: on TCP and stdin the header line `<reqid> frame <kind> <nbytes>\n`
    /// followed by exactly `nbytes` bytes; on WebSocket one binary message holding the same
    /// header line and bytes. `pending` counts a subscription's frame bytes not yet written;
    /// the writer subtracts each frame's bytes once it is on the wire.
    Frame {
        header: String,
        bytes: Vec<u8>,
        pending: Option<Arc<AtomicUsize>>,
    },
}

impl Out {
    /// The message as it goes on the wire, releasing a frame's pending bytes.
    pub fn into_wire(self) -> Vec<u8> {
        match self {
            Out::Line(line) => line.into_bytes(),
            Out::Frame { header, bytes, pending } => {
                if let Some(pending) = pending {
                    pending.fetch_sub(bytes.len(), Ordering::Relaxed);
                }
                let mut wire = header.into_bytes();
                wire.extend_from_slice(&bytes);
                wire
            }
        }
    }
}

/// Per-session identity. Lets the worker tear down long-lived
/// subscriptions when a connection disappears without an explicit stop.
pub type ConnectionId = u64;

#[derive(Debug)]
pub enum Cmd {
    /// Install a dataflow.
    /// `id_hint` — the client-chosen name the dataflow is installed under.
    /// `bindings` — `label -> trace`, where the label is a root input's (`0` for `input 0`,
    /// `edges` for `input edges`) and the trace a published one. A bound input reads the
    /// trace instead of being fed.
    /// `program` — DDIR text, inline (`load … begin` … `end-load`) or read
    /// from a file (`load <name> from <path>`).
    /// `explain` — `explain` or `explain=debug`: apply the explanation rewrite,
    /// with `debug` tapping every demand collection with an inspect; the query
    /// input is labelled `query`, and the demand sets are its exports.
    Load {
        id_hint: String,
        width: usize,
        bindings: BTreeMap<String, String>,
        program: String,
        explain: Option<bool>,
    },
    /// Print preparation stages without installing, using the live export catalog and
    /// binding inputs as a load does.
    Plan { name: String, program: String, width: usize, bindings: BTreeMap<String, String> },
    /// Drop the named dataflow. Fails if any export of this dataflow is
    /// still imported by another live dataflow or held by a reader.
    Drop { name: String },
    /// List held names.
    List,
    /// One-shot snapshot of a named trace, optionally of one key (text, read at the trace's key
    /// shape): one text line per row, columns with `as columns`, or binary frames with `as corgi`.
    Peek { name: String, key: Option<String>, as_of: Option<HostTime>, format: ReadFormat },
    /// Persistent subscription to a named trace in the same formats as `peek`.
    Tail { name: String, format: ReadFormat },
    /// Cancel a previous `tail` (matched by its reqid).
    Stop { tail_reqid: ReqId },
    /// Update `input` of `prog` with one row, read into columns at
    /// the input's declared shapes, at `time` (None for `time=now`).
    /// Identity and ordering of writes are convention, not enforcement:
    /// cooperating clients include their session name and an ordering id in
    /// the data, and programs resolve contention over those facts (see
    /// demo/claims.txt, demo/txn.txt).
    Feed {
        prog: String,
        input: InputId,
        columns: Updates,
        time: Option<HostTime>,
    },
    /// Atomically stage many rows, read into columns at the input's declared
    /// shapes, into one program input at the supplied time or the `time=now` frontier.
    FeedColumns {
        prog: String,
        input: InputId,
        columns: Updates,
        time: Option<HostTime>,
    },
    /// Stage many rows, read into columns at the input's declared shapes, into one
    /// program input, each at its own time: a framed feed whose frame has a time lane.
    FeedTimed {
        prog: String,
        input: InputId,
        columns: Updates,
        times: Vec<Vec<u64>>,
    },
    /// Advance one input’s write frontier.
    /// `seal <prog> <in> <frontier>`.
    Seal { prog: String, input: InputId, frontier: Antichain<HostTime> },
    /// Fill one program input from a source the server reads itself — a published trace or a file of integer rows —
    /// each worker taking its shard, so no row crosses the wire.
    /// `feed <prog> <in> time=<point|now> from <source> [diff=<d>]`.
    Source {
        prog: String,
        input: InputId,
        time: Option<HostTime>,
        source: String,
        diff: Diff,
    },
    /// Wait until every program's outputs have caught up with their inputs. `spin`.
    Spin,
    /// Sample and advance only diagnostic inputs.
    SampleDiagnostics,
    Trim { trace: String, frontier: Option<HostTime> },
    /// End the session.
    Exit,
    /// The commands between `open` and `shut`, run back to back with one answer.
    Group { members: Vec<Cmd> },
}

/// A command ready to broadcast to the worker group. Protocol-only tail
/// lifecycle wraps the typed server command vocabulary rather than leaking
/// response channels into the dataflow.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub enum PreparedCommand {
    Server(ServerCommand),
    /// A group's commands, in order.
    Group(Vec<ServerCommand>),
    Plan { name: String, program: String, width: usize, bindings: BTreeMap<String, String> },
    Peek { name: String, key: Option<String>, as_of: Option<HostTime>, format: ReadFormat },
    Tail { name: String, format: ReadFormat },
    Stop { tail_reqid: ReqId },
}

/// Input shapes shared by all sessions.
/// A feed waits for worker 0 to resolve prior loads and drops of its program.
/// Workers still check feeds against live inputs in case another session changes them.
#[derive(Clone, Default)]
pub struct Catalog {
    programs: Arc<Mutex<Programs>>,
    settled: Arc<Condvar>,
}

type Inputs = HashMap<InputId, ColumnShapes>;

#[derive(Default)]
struct Programs {
    installed: HashMap<String, Inputs>,
    // Some carries a load, None marks a drop.
    pending: HashMap<String, VecDeque<Option<Inputs>>>,
}

impl Catalog {
    /// Queue loads and drops in exactly the order worker 0 will see them, even across
    /// sessions. Hold the lock only through the unbounded channel send.
    pub fn enqueue(&self, event: ControlEvent, tx: &Sender<ControlEvent>) -> Result<(), ()> {
        let ControlEvent::Request(Request { kind: Ok(PreparedCommand::Server(command)), .. }) = &event
            else { return tx.send(event).map_err(|_| ()) };
        let (name, inputs) = match command {
            ServerCommand::Install { name, program } => {
                let mut inputs = Inputs::new();
                for import in &program.root.imports {
                    if let (Source::Input(label), Some(shape)) = (&import.from, &import.shape) {
                        inputs.insert(label.clone(), interactive::shapes::columns(shape));
                    }
                }
                (name, Some(inputs))
            }
            ServerCommand::Drop { name } => (name, None),
            _ => return tx.send(event).map_err(|_| ()),
        };
        let name = name.clone();
        let mut programs = self.programs.lock().unwrap();
        tx.send(event).map_err(|_| ())?;
        programs.pending.entry(name).or_default().push_back(inputs);
        Ok(())
    }

    /// Worker 0 resolves each queued load or drop before answering its client.
    pub fn completed(&self, name: &str, success: bool) {
        let mut programs = self.programs.lock().unwrap();
        let pending = programs.pending.get_mut(name).expect("catalog change was queued");
        let inputs = pending.pop_front().expect("pending catalog change");
        if pending.is_empty() {
            programs.pending.remove(name);
            self.settled.notify_all();
        }
        if success {
            if let Some(inputs) = inputs { programs.installed.insert(name.to_owned(), inputs); }
            else { programs.installed.remove(name); }
        }
    }

    /// The declared shapes of `prog`'s `input`, by its label.
    fn shape(&self, prog: &str, input: &InputId) -> Result<ColumnShapes, String> {
        // Either a duplicate load or its predecessor may be refused.
        // Only the worker knows which inputs are installed.
        let programs = self.settled.wait_while(self.programs.lock().unwrap(), |p| p.pending.contains_key(prog)).unwrap();
        let inputs = programs.installed.get(prog).ok_or_else(|| format!("no program {prog:?}"))?;
        inputs.get(input).cloned().ok_or_else(|| interactive::server::no_input(prog, input))
    }

    /// A reader of rows for `prog`'s `input`, at its declared shapes.
    fn decoder(&self, prog: &str, input: &InputId) -> Result<FeedDecoder, String> {
        let (key, val) = self.shape(prog, input)?;
        Ok(FeedDecoder::new(&key, &val))
    }
}

/// Parse and lower the expensive parts of a protocol command on its session
/// thread. Every worker receives the same typed program, and malformed DDIR
/// never reaches a Timely worker.
pub fn prepare(command: Cmd) -> Result<PreparedCommand, String> {
    let command = match command {
        Cmd::Load {
            id_hint,
            width,
            bindings,
            program,
            explain,
        } => {
            let mut program = catch_unwind(AssertUnwindSafe(|| {
                interactive::lower::lower_tree_at_width(interactive::parse::pipe::parse(&program),
                    bindings.iter().map(|(label, trace)| (label.as_str(), trace.as_str())), width)
            }))
            .map_err(panic_message)??;
            // The rewrite precedes the passes, which install runs (its rules assume single-op Linears).
            if let Some(debug) = explain {
                let options = interactive::explain::Options { debug_inspects: debug };
                program = catch_unwind(AssertUnwindSafe(|| interactive::explain::try_explain_with(&program, options)))
                    .map_err(panic_message)??;
            }
            ServerCommand::Install { name: id_hint, program }
        }
        Cmd::Plan { name, program, width, bindings } => return Ok(PreparedCommand::Plan { name, program, width, bindings }),
        Cmd::Drop { name } => ServerCommand::Drop { name },
        Cmd::List => ServerCommand::List,
        Cmd::Peek { name, key, as_of, format } => return Ok(PreparedCommand::Peek { name, key, as_of, format }),
        Cmd::Tail { name, format } => return Ok(PreparedCommand::Tail { name, format }),
        Cmd::Stop { tail_reqid } => return Ok(PreparedCommand::Stop { tail_reqid }),
        Cmd::Feed { prog, input, columns, time } => ServerCommand::Feed { prog, input, columns, time },
        Cmd::FeedColumns { prog, input, columns, time } => ServerCommand::FeedBatch { prog, input, columns, times: FeedTimes::Shared(time) },
        Cmd::FeedTimed { prog, input, columns, times } => {
            let width = times.iter().rposition(|lane| lane.iter().any(|&x| x != 0)).map_or(0, |i| i + 1);
            let least = least_times(&times[..width], columns.len());
            ServerCommand::FeedBatch { prog, input, columns, times: FeedTimes::PerRow { lanes: times, least, width } }
        },
        Cmd::Seal { prog, input, frontier } => ServerCommand::Seal { prog, input, frontier },
        Cmd::Source { prog, input, source, diff, time } => ServerCommand::Load { prog, input, source, diff, time },
        Cmd::Trim { trace, frontier } => ServerCommand::Trim { trace, frontier },
        Cmd::Spin => ServerCommand::Spin,
        Cmd::SampleDiagnostics => ServerCommand::SampleDiagnostics,
        Cmd::Exit => ServerCommand::Exit,
        Cmd::Group { members } => {
            let members = members.into_iter().enumerate().map(|(position, member)| match prepare(member) {
                Ok(PreparedCommand::Server(prepared)) => Ok(prepared),
                Ok(_) => Err(format!("command {}: a group holds only feed, seal, trim and spin", position + 1)),
                Err(error) => Err(format!("command {}: {error}", position + 1)),
            }).collect::<Result<_, _>>()?;
            return Ok(PreparedCommand::Group(members));
        }
    };
    Ok(PreparedCommand::Server(command))
}

/// Minimal row times for the whole frame. In two dimensions, sorting by x (then y)
/// means a point is minimal exactly when its y is smaller than all preceding y's.
/// With three or more coordinates, each row is inserted into an antichain.
/// For N mutually incomparable row times, this takes O(N²) point comparisons.
fn least_times(lanes: &[Vec<u64>], rows: usize) -> Vec<HostTime> {
    match lanes {
        [] if rows == 0 => Vec::new(),
        [] => vec![host_time(0)],
        [lane] => vec![host_time(*lane.iter().min().expect("nonzero lane"))],
        [xs, ys] => {
            let mut points: Vec<_> = xs.iter().copied().zip(ys.iter().copied()).collect();
            points.sort_unstable();
            let mut best_y = None;
            points.into_iter().filter_map(|(x, y)| {
                if best_y.is_some_and(|best| best <= y) { return None; }
                best_y = Some(y);
                Some(host_point([x, y]).expect("validated frame"))
            }).collect()
        }
        _ => {
            let mut least: Antichain<_> = (0..rows).map(|i| host_point(lanes.iter().map(|lane| lane[i])).expect("validated frame")).collect();
            least.drain().collect()
        }
    }
}

fn panic_message(panic: Box<dyn Any + Send>) -> String {
    if let Some(s) = panic.downcast_ref::<&str>() {
        (*s).to_string()
    } else if let Some(s) = panic.downcast_ref::<String>() {
        s.clone()
    } else {
        format!("DDIR parser panicked ({})", type_name_of_val(&panic))
    }
}

/// A prepared request: reqid plus the command (or a parse/lowering error).
#[derive(Debug)]
pub struct Request {
    pub reqid: ReqId,
    pub kind: Result<PreparedCommand, String>,
    /// Where to route responses for this request (and, for `tail`, all
    /// subsequent batches until `stop`). Cloned from the per-connection
    /// outbound sender.
    pub resp: RespSender,
    /// Originating session; lets the worker tear down per-connection
    /// state (tails) when this session ends.
    pub connection_id: ConnectionId,
}

/// State carried between lines so the parser can splice a multi-line load or
/// feed body together. The parser hands back a request id with its parsed
/// command (or parse error), or `None` when more lines are required.
#[derive(Default)]
pub struct LineParser {
    /// The input shapes feeds are read at.
    catalog: Catalog,
    pending_load: Option<PendingLoad>,
    pending_feed: Option<PendingFeed>,
    pending_frame: Option<PendingFrame>,
    pending_group: Option<PendingGroup>,
    auto_reqid_counter: u64,
    max_load_bytes: usize,
    max_feed_bytes: usize,
}

/// Tokens that introduce a command. If a line begins with one of these
/// instead of an explicit reqid, the parser synthesizes a reqid.
const COMMAND_KEYWORDS: &[&str] = &[
    "load", "plan", "drop", "list", "peek", "tail", "stop", "exit", "feed",
    "seal", "trim", "spin", "diag", "open", "shut",
];

/// Program-size gate: a `load` body larger than this is rejected at intake,
/// before parsing — installs are cheap to request and costly to render, so
/// the cap is the first line of defense against installation as denial of
/// service. Override with `DDIR_MAX_PROGRAM_BYTES`.
fn max_program_bytes() -> usize {
    std::env::var("DDIR_MAX_PROGRAM_BYTES")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(65536)
}

/// A framed feed is accumulated on its session thread before admission. Keep
/// that buffering bounded while allowing the 100k-row performance regime.
fn max_feed_bytes() -> usize {
    std::env::var("DDIR_MAX_FEED_BYTES")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(16 * 1024 * 1024)
}

struct PendingLoad {
    plan: bool,
    reqid: ReqId,
    id_hint: String,
    width: usize,
    bindings: BTreeMap<String, String>,
    explain: Option<bool>,
    body: String,
    /// Set once the body exceeds the size gate; the rest of the body is
    /// swallowed (not stored) and `end-load` reports this error, so an
    /// oversized upload cannot make the parser misread body text as commands.
    poisoned: Option<String>,
}

/// Where a batch obtains its update times. A shared `None` resolves on the workers.
enum BatchTime {
    Shared(Option<HostTime>),
    PerRow,
}

struct PendingFeed {
    time: BatchTime,
    times: Vec<Vec<u64>>,
    reqid: ReqId,
    prog: String,
    input: InputId,
    /// The rows so far, read at the input's declared shapes; `None` for an input with none.
    rows: Option<FeedDecoder>,
    bytes: usize,
    /// Malformed and oversized bodies are swallowed through `end-feed`, then
    /// reported once; no partial command reaches the worker group.
    poisoned: Option<String>,
}

/// A `feed … frame <nbytes>` whose bytes are still to come.
struct PendingFrame {
    time: BatchTime,
    reqid: ReqId,
    prog: String,
    input: InputId,
    nbytes: usize,
    /// The input's declared shapes, or why the frame will be refused: its bytes are read
    /// past (not kept) and the error reported in its place.
    shape: Result<ColumnShapes, String>,
}

/// An `open` whose `shut` is still to come: the commands read since.
struct PendingGroup {
    reqid: ReqId,
    members: Vec<Cmd>,
    /// Why the group will be refused at its `shut`. Later commands are read and dropped, so the
    /// lines of a refused group are never read as commands of their own.
    poisoned: Option<String>,
}

impl PendingGroup {
    /// Add the group's next command, or refuse the group.
    fn push(&mut self, command: Result<Cmd, String>) {
        if self.poisoned.is_some() { return; }
        let position = self.members.len() + 1;
        match command {
            Ok(member @ (Cmd::Feed { .. } | Cmd::FeedColumns { .. } | Cmd::FeedTimed { .. } | Cmd::Source { .. }
                | Cmd::Seal { .. } | Cmd::Trim { .. } | Cmd::Spin)) => self.members.push(member),
            Ok(_) => self.poisoned = Some(format!("command {position}: a group holds only feed, seal, trim and spin")),
            Err(error) => self.poisoned = Some(format!("command {position}: {error}")),
        }
    }
}

impl LineParser {
    pub fn new(catalog: Catalog) -> Self {
        LineParser {
            catalog,
            max_load_bytes: max_program_bytes(),
            max_feed_bytes: max_feed_bytes(),
            ..Self::default()
        }
    }

    /// Test hook: a parser with an explicit program-size cap.
    #[cfg(test)]
    fn with_cap(max_load_bytes: usize) -> Self {
        LineParser {
            max_load_bytes,
            max_feed_bytes: max_load_bytes,
            ..Self::default()
        }
    }

    /// Feed one input line; return `Some((reqid, parsed))` if the line
    /// completes a command (single-line or end of a multi-line body),
    /// else `None` to indicate more input is required. The caller pairs
    /// the result with a per-connection response sender to form a
    /// `Request`. Between `open` and `shut` the command completed is the
    /// group, at its `shut`.
    pub fn feed(&mut self, line: &str) -> Option<(ReqId, Result<Cmd, String>)> {
        let parsed = self.read_command(line)?;
        self.gather(parsed)
    }

    /// Inside a group, a completed command joins the group rather than going to the workers.
    fn gather(&mut self, parsed: (ReqId, Result<Cmd, String>)) -> Option<(ReqId, Result<Cmd, String>)> {
        match &mut self.pending_group {
            Some(group) => { group.push(parsed.1); None }
            None => Some(parsed),
        }
    }

    /// `open`: the commands up to `shut` form a group. An `open` inside a group refuses it.
    fn open_group(&mut self, reqid: ReqId, args: &[&str]) {
        match &mut self.pending_group {
            Some(group) => group.push(Err("a group cannot open inside another".into())),
            None => {
                let poisoned = (!args.is_empty()).then(|| "open: expected no arguments".to_string());
                self.pending_group = Some(PendingGroup { reqid, members: Vec::new(), poisoned });
            }
        }
    }

    /// `shut`: the group, answered on the reqid of its `open`. A `shut` may repeat that reqid.
    fn shut_group(&mut self, reqid: ReqId, explicit: bool, args: &[&str]) -> Option<(ReqId, Result<Cmd, String>)> {
        let Some(group) = self.pending_group.take() else {
            return Some((reqid, Err("shut: no group is open".into())));
        };
        let refusal = group.poisoned.or_else(|| {
            if !args.is_empty() {
                Some("shut: expected no arguments".into())
            } else if explicit && reqid != group.reqid {
                Some(format!("shut: {reqid:?} is not the group, which opened as {:?}", group.reqid))
            } else {
                None
            }
        });
        Some((group.reqid, refusal.map_or(Ok(Cmd::Group { members: group.members }), Err)))
    }

    /// One line, as [`feed`](Self::feed) reads it, but without gathering groups.
    fn read_command(&mut self, line: &str) -> Option<(ReqId, Result<Cmd, String>)> {
        // A text batch fixes its target once, then accepts compact rows until
        // `end-feed`. Parse and buffer the whole body on the session thread so
        // the worker group sees either one complete command or no command.
        if let Some(ref mut pending) = self.pending_feed {
            let trimmed = line.trim();
            let mut parts = trimmed.split_whitespace();
            let first = parts.next();
            let second = parts.next();
            let third = parts.next();
            let explicit_end = first == Some(pending.reqid.as_str())
                && second == Some("end-feed")
                && third.is_none();
            let bare_end = first == Some("end-feed") && second.is_none();
            if explicit_end || bare_end {
                let done = self.pending_feed.take().unwrap();
                if let Some(err) = done.poisoned {
                    return Some((done.reqid, Err(err)));
                }
                let columns = done.rows.expect("an unpoisoned feed has its input's shapes").finish();
                let (prog, input) = (done.prog, done.input);
                let command = match done.time {
                    BatchTime::PerRow => Cmd::FeedTimed { prog, input, columns, times: done.times },
                    BatchTime::Shared(time) => Cmd::FeedColumns { prog, input, columns, time },
                };
                return Some((done.reqid, Ok(command)));
            }

            pending.bytes = pending.bytes.saturating_add(line.len() + 1);
            if pending.poisoned.is_none() && pending.bytes > self.max_feed_bytes {
                pending.poisoned = Some(format!(
                    "feed: body exceeds {} bytes (DDIR_MAX_FEED_BYTES)",
                    self.max_feed_bytes
                ));
                pending.rows = None;
            }
            if pending.poisoned.is_some() || trimmed.is_empty() || trimmed.starts_with('#') {
                return None;
            }
            let rows = pending.rows.as_mut().expect("an unpoisoned feed has its input's shapes");
            let row = rows.len() + 1;
            let result = rows.push_line_with_time(trimmed).and_then(|time| match (&pending.time, time) {
                (BatchTime::Shared(_), None) => Ok(()),
                (BatchTime::PerRow, Some(t)) => {
                    let point = parse_point(t)?;
                    pending.times.resize_with(pending.times.len().max(point.len()), || vec![0; row - 1]);
                    for (coord, lane) in pending.times.iter_mut().enumerate() {
                        lane.push(point.get(coord).copied().map_or(0, u64::from));
                    }
                    Ok(())
                }
                (BatchTime::PerRow, None) => Err("supply time=T on every row or on the batch header".into()),
                (BatchTime::Shared(_), Some(_)) => Err("time= already supplied on the batch header".into()),
            });
            if let Err(error) = result {
                pending.poisoned = Some(format!("feed row {row}: {error}"));
                pending.rows = None;
            }
            return None;
        }

        // Inside a pending load/plan body: every line is literal program text
        // until `<reqid> end-load` (or `end-plan`) or `<id_hint> end-load`. The id_hint
        // form is the friendly default when the load was auto-reqid'd
        // (so the user can type `gen end-load` after `load gen … begin`
        // without having to know the minted reqid).
        if let Some(ref mut pl) = self.pending_load {
            let trimmed = line.trim_end_matches(['\r', '\n']);
            let mut parts = trimmed.split_whitespace();
            if let (Some(tok0), Some(tok1), None) = (parts.next(), parts.next(), parts.next()) {
                let end = if pl.plan { "end-plan" } else { "end-load" };
                if (tok0 == pl.reqid || canonical(tok0) == pl.id_hint) && tok1 == end {
                    let done = self.pending_load.take().unwrap();
                    if let Some(err) = done.poisoned {
                        return Some((done.reqid, Err(err)));
                    }
                    return Some((
                        done.reqid,
                        Ok(if done.plan {
                            Cmd::Plan { name: done.id_hint, program: done.body, width: done.width, bindings: done.bindings }
                        } else {
                            Cmd::Load {
                                id_hint: done.id_hint,
                                width: done.width,
                                bindings: done.bindings,
                                program: done.body,
                                explain: done.explain,
                            }
                        }),
                    ));
                }
            }
            if pl.poisoned.is_none() {
                pl.body.push_str(trimmed);
                pl.body.push('\n');
                if pl.body.len() > self.max_load_bytes {
                    pl.poisoned = Some(format!(
                        "{}: program body exceeds {} bytes (DDIR_MAX_PROGRAM_BYTES)",
                        if pl.plan { "plan" } else { "load" }, self.max_load_bytes
                    ));
                    pl.body = String::new();
                }
            }
            return None;
        }

        let trimmed = line.trim();
        // Blank lines and `#` comments are skipped between commands. Body
        // handling above decides whether they are literal or ignorable.
        if trimmed.is_empty() || trimmed.starts_with('#') {
            return None;
        }
        let mut toks = trimmed.split_whitespace();
        let first = toks.next()?;
        // If the line starts with a known command, mint a reqid so the
        // user can type bare `list`, `spin`, `peek foo` without a
        // hand-rolled tag. The minted reqid is echoed in the response
        // so it can still be used with e.g. `stop <reqid>`.
        let bare = COMMAND_KEYWORDS.contains(&first);
        let (reqid, cmd) = if bare {
            self.auto_reqid_counter += 1;
            (format!("_{}", self.auto_reqid_counter), first)
        } else {
            // Normal `<reqid> <cmd> ...` form.
            let cmd = match toks.next() {
                Some(c) => c,
                None => return Some((first.to_string(), Err("missing command".into()))),
            };
            (first.to_string(), cmd)
        };
        let rest: Vec<&str> = toks.collect();
        match cmd {
            "open" => { self.open_group(reqid, &rest); return None; }
            "shut" => return self.shut_group(reqid, !bare, &rest),
            _ => {}
        }
        match parse_cmd(cmd, &rest, &self.catalog) {
            ParseOutcome::Cmd(c) => Some((reqid, Ok(c))),
            ParseOutcome::Err(e) => Some((reqid, Err(e))),
            ParseOutcome::BeginLoad {
                plan,
                id_hint,
                width,
                bindings,
                explain,
            } => {
                self.pending_load = Some(PendingLoad {
                    plan,
                    reqid,
                    id_hint,
                    width,
                    bindings,
                    explain,
                    body: String::new(),
                    poisoned: None,
                });
                None
            }
            ParseOutcome::BeginFeed { prog, input, time } => {
                // A feed to an input with no declared shapes is read through to its end, then refused.
                let (rows, poisoned) = match self.catalog.decoder(&prog, &input) {
                    Ok(rows) => (Some(rows), None),
                    Err(error) => (None, Some(format!("feed: {error}"))),
                };
                let (time, poisoned) = match time { Ok(time) => (time, poisoned), Err(error) => (BatchTime::PerRow, Some(error)) };
                self.pending_feed = Some(PendingFeed { reqid, prog, input, time, times: Vec::new(), rows, bytes: 0, poisoned });
                None
            }
            ParseOutcome::BeginFrame { prog, input, nbytes, time } => {
                let (time, error) = match time { Ok(time) => (time, None), Err(e) => (BatchTime::PerRow, Some(e)) };
                let shape = if let Some(error) = error { Err(error) } else if nbytes > self.max_feed_bytes {
                    Err(format!("feed: a frame of {nbytes} bytes exceeds {} bytes (DDIR_MAX_FEED_BYTES)", self.max_feed_bytes))
                } else {
                    self.catalog.shape(&prog, &input).map_err(|error| format!("feed: {error}"))
                };
                self.pending_frame = Some(PendingFrame { reqid, prog, input, nbytes, shape, time });
                None
            }
        }
    }

    /// True if waiting for the terminator of a multi-line body. WS transport
    /// uses this to forward blank-line body content verbatim.
    pub fn awaiting_body(&self) -> bool {
        self.pending_load.is_some() || self.pending_feed.is_some()
    }

    /// The bytes a `feed … frame` header announced, which must be read next and handed to
    /// [`frame`](Self::frame), and whether they are wanted: a frame to be refused (too large, or
    /// for an input with no declared shapes) is read past, not kept.
    pub fn frame_bytes(&self) -> Option<(usize, bool)> {
        self.pending_frame.as_ref().map(|frame| (frame.nbytes, frame.shape.is_ok()))
    }

    /// Complete a pending `feed … frame` with its bytes (none, for one read past): the updates,
    /// checked against the input's declared shapes, as one command, or why they are refused.
    pub fn frame(&mut self, payload: &[u8]) -> Option<(ReqId, Result<Cmd, String>)> {
        let parsed = self.read_frame(payload)?;
        self.gather(parsed)
    }

    /// A frame's bytes, as [`frame`](Self::frame) reads them, but without gathering groups.
    fn read_frame(&mut self, payload: &[u8]) -> Option<(ReqId, Result<Cmd, String>)> {
        let frame = self.pending_frame.take()?;
        let columns = frame.shape.and_then(|shape| {
            if payload.len() != frame.nbytes {
                return Err(format!("feed: a frame of {} bytes, but {} arrived", frame.nbytes, payload.len()));
            }
            interactive::runtime::frame::decode_feed(payload, &shape, self.max_feed_bytes as u64).map_err(|error| format!("feed: {error}"))
        });
        let (prog, input) = (frame.prog, frame.input);
        Some((frame.reqid, columns.and_then(|(columns, times)| match (frame.time, times.is_empty()) {
            (BatchTime::PerRow, false) => Ok(Cmd::FeedTimed { prog, input, columns, times }),
            (BatchTime::Shared(time), true) => Ok(Cmd::FeedColumns { prog, input, columns, time }),
            (BatchTime::PerRow, true) => Err("feed: a frame without time lanes requires time=T or time=now on its header".into()),
            (BatchTime::Shared(_), false) => Err("feed: a frame with time lanes already supplies per-row times; omit the header time".into()),
        })))
    }
}

enum ParseOutcome {
    Cmd(Cmd),
    Err(String),
    BeginLoad {
        plan: bool,
        id_hint: String,
        width: usize,
        bindings: BTreeMap<String, String>,
        explain: Option<bool>,
    },
    BeginFeed {
        time: Result<BatchTime, String>,
        prog: String,
        input: InputId,
    },
    BeginFrame {
        time: Result<BatchTime, String>,
        prog: String,
        input: InputId,
        nbytes: usize,
    },
}


/// Strip a recognized read format from the end of a command.
fn read_format<'a, 'b>(args: &'a [&'b str]) -> (&'a [&'b str], ReadFormat) {
    match args {
        [rest @ .., "as", "columns"] => (rest, ReadFormat::Columns),
        [rest @ .., "as", "corgi"] => (rest, ReadFormat::Corgi),
        _ => (args, ReadFormat::Rows),
    }
}

fn write_frontier(text: &str) -> Result<Antichain<HostTime>, String> {
    if text == "[]" { return Ok(Antichain::new()); }
    if text.starts_with("[[") {
        let points: Vec<Vec<interactive::server::Coord>> = serde_json::from_str(text).map_err(|_| format!("invalid frontier {text:?}"))?;
        let limit = interactive::runtime::frame::MAX_LANES as usize;
        if points.iter().any(|p| !(1..=limit).contains(&p.len())) { return Err(format!("a frontier point needs 1 to {limit} coordinates")); }
        return Ok(points.into_iter().map(|coords| HostTime::new(coords.into())).collect());
    }
    parse_point(text).map(Antichain::from_elem)
}

/// Published readers currently retain history from a single point, or release it with [].
fn read_floor(text: &str) -> Result<Option<HostTime>, String> {
    if text == "[]" { Ok(None) } else { parse_point(text).map(Some) }
}

fn parse_cmd(cmd: &str, args: &[&str], catalog: &Catalog) -> ParseOutcome {
    match cmd {
        "plan" | "load" => {
            let plan = cmd == "plan";
            // Two forms. `load <name> from <path> [options]` installs a program
            // file, read here on the session thread. `load <name> [options] begin`
            // switches the parser into
            // body-collection mode; subsequent lines are program text terminated by
            // `<reqid> end-load`. Options: `explain`, `explain=debug`, `width=N`, `label=trace`.
            let usage = if plan {
                "plan: expected `<name> from <path> [width=N] [label=trace ...]` or `<name> [width=N] [label=trace ...] begin`"
            } else {
                "load: expected `<name> from <path> [options]` or `<name> [options] begin`"
            };
            let Some((id_hint, rest)) = args.split_first() else {
                return ParseOutcome::Err(usage.into());
            };
            let (path, options): (Option<&str>, &[&str]) = match rest {
                ["from", path, options @ ..] => (Some(path), options),
                [options @ .., "begin"] => (None, options),
                _ => return ParseOutcome::Err(usage.into()),
            };
            let mut bindings = BTreeMap::new();
            let mut explain = None;
            let mut width = None;
            for tok in options {
                match *tok {
                    "explain" | "explain=debug" if plan => return ParseOutcome::Err("plan: explain is only available on load".into()),
                    "explain" => { explain = Some(false); continue; }
                    "explain=debug" => { explain = Some(true); continue; }
                    _ => {}
                }
                let Some((k, v)) = tok.split_once('=') else {
                    if plan { return ParseOutcome::Err(usage.into()); }
                    return ParseOutcome::Err(format!(
                        "load: argument {:?} must be `width=N`, `explain`, `explain=debug`, or `label=trace`",
                        tok
                    ));
                };
                if k == "width" && v.bytes().all(|c| c.is_ascii_digit()) {
                    let n = match parse_width(v) {
                        Ok(n) => n,
                        Err(e) => return ParseOutcome::Err(format!("{cmd}: {e}")),
                    };
                    if width.replace(n).is_some() { return ParseOutcome::Err(format!("{cmd}: duplicate width")); }
                    continue;
                }
                if bindings.insert(InputId::parse(k).label(), v.to_string()).is_some() {
                    return ParseOutcome::Err(format!("{cmd}: duplicate binding for {:?}", k));
                }
            }
            let width = width.unwrap_or(1);
            let id_hint = canonical(id_hint);
            match path {
                // A file the server reads itself is not an upload, so the program-size
                // gate (an intake defense) does not apply to it.
                Some(path) => match std::fs::read_to_string(path) {
                    Ok(program) if plan => ParseOutcome::Cmd(Cmd::Plan { name: id_hint, program, width, bindings }),
                    Ok(program) => ParseOutcome::Cmd(Cmd::Load {
                        id_hint,
                        width,
                        bindings,
                        program,
                        explain,
                    }),
                    Err(error) => ParseOutcome::Err(format!("{cmd}: cannot read {path:?}: {error}")),
                },
                None => ParseOutcome::BeginLoad {
                    plan,
                    id_hint,
                    width,
                    bindings,
                    explain,
                },
            }
        }
        "feed" => {
            // An input is `<prog> <in>` or `<prog>::<in>`, and `<in>` is its position or its name.
            let joined: Vec<&str>;
            let args = match args.split_first() {
                Some((first, rest)) if first.contains("::") => {
                    let (prog, input) = first.split_once("::").unwrap();
                    joined = [prog, input].into_iter().chain(rest.iter().copied()).collect();
                    &joined[..]
                }
                _ => args,
            };
            let [prog, input, body @ ..] = args else {
                return ParseOutcome::Err("feed: expected a program and input".into());
            };
            let mut options = body.iter().filter_map(|s| s.strip_prefix("time="));
            let time = match (options.next(), options.next()) {
                (_, Some(_)) => Err("feed: time= supplied twice".into()),
                (Some("now"), None) => Ok(BatchTime::Shared(None)),
                (Some(t), None) => parse_point(t).map(|p| BatchTime::Shared(Some(p))),
                (None, None) => Ok(BatchTime::PerRow),
            };
            let args: Vec<_> = [*prog, *input].into_iter().chain(body.iter().copied().filter(|s| !s.starts_with("time="))).collect();
            let args = args.as_slice();
            if let [prog, input, "begin"] = args {
                return ParseOutcome::BeginFeed { prog: canonical(prog), input: InputId::parse(input), time };
            }
            if let [prog, input, "frame", nbytes] = args {
                let Ok(nbytes) = nbytes.parse() else {
                    return ParseOutcome::Err(format!("feed: <nbytes> must be a number, got {nbytes:?}"));
                };
                return ParseOutcome::BeginFrame { prog: canonical(prog), input: InputId::parse(input), nbytes, time };
            }
            let time = match time { Ok(time) => time, Err(error) => return ParseOutcome::Err(error) };
            if let [prog, input, "from", source, rest @ ..] = args {
                let time = match time {
                    BatchTime::Shared(point) => point,
                    BatchTime::PerRow => return ParseOutcome::Err("feed from a source requires time=T or time=now".into()),
                };
                let diff = match rest {
                    [] => Ok(1),
                    [arg] => arg
                        .strip_prefix("diff=")
                        .and_then(|d| d.parse().ok())
                        .ok_or_else(|| format!("feed: expected diff=<integer>, got {arg:?}")),
                    _ => Err("feed: expected `<prog> <in> from <source> [diff=<d>]`".to_string()),
                };
                return match diff {
                    Ok(diff) => ParseOutcome::Cmd(Cmd::Source {
                        prog: canonical(prog),
                        input: InputId::parse(input),
                        time,
                        source: (*source).to_string(),
                        diff,
                    }),
                    Err(error) => ParseOutcome::Err(error),
                };
            }
            // Syntax: `feed <prog> <in> <key> [val=<v>] time=<t> [diff=<d>]`
            // A `<v>`/`<key>` is a value of the input's declared shape, written
            // without spaces (see `interactive::runtime::feed`).
            if args.len() < 3 {
                return ParseOutcome::Err(
                    format!("{cmd}: expected a program, input and row"),
                );
            }
            let prog = canonical(args[0]);
            let input = InputId::parse(args[1]);
            let key = args[2];
            let mut val = None;
            let mut diff: Diff = 1;
            for tok in &args[3..] {
                if let Some(v) = tok.strip_prefix("val=") {
                    val = Some(v);
                } else if let Some(d) = tok.strip_prefix("diff=") {
                    diff = match d.parse() {
                        Ok(d) => d,
                        Err(_) => {
                            return ParseOutcome::Err(format!(
                                "feed: diff= must be an integer, got {:?}",
                                d
                            ))
                        }
                    };
                } else {
                    return ParseOutcome::Err(format!("feed: unrecognized argument {:?}", tok));
                }
            }
            let BatchTime::Shared(time) = time else {
                return ParseOutcome::Err("feed: a row requires time=T or time=now".into());
            };
            let mut row = match catalog.decoder(&prog, &input) {
                Ok(row) => row,
                Err(e) => return ParseOutcome::Err(format!("feed: {e}")),
            };
            if let Err(e) = row.push(key, val, diff) {
                return ParseOutcome::Err(format!("feed: {e}"));
            }
            ParseOutcome::Cmd(Cmd::Feed { prog, input, columns: row.finish(), time })
        }
        "seal" => {
            // The input is `<prog> <in>` or `<prog>::<in>`, and `<in>` is its position or its name.
            let (prog, input, time) = match args {
                [prog, input, time] => (*prog, *input, *time),
                [target, time] if target.contains("::") => { let (prog, input) = target.split_once("::").unwrap(); (prog, input, *time) }
                _ => return ParseOutcome::Err(format!("{cmd}: expected `<prog> <in> <frontier>` or `<prog>::<in> <frontier>`")),
            };
            match write_frontier(time) {
                Ok(frontier) => ParseOutcome::Cmd(Cmd::Seal { prog: canonical(prog), input: InputId::parse(input), frontier }),
                Err(error) => ParseOutcome::Err(format!("{cmd}: {error}")),
            }
        }
        "drop" => match args {
            [name] => ParseOutcome::Cmd(Cmd::Drop { name: canonical(name) }),
            _ => ParseOutcome::Err("drop: expected `<name>`".into()),
        },
        "list" => match args {
            [] => ParseOutcome::Cmd(Cmd::List),
            _ => ParseOutcome::Err("list: takes no arguments".into()),
        },
        "peek" => {
            let (args, format) = read_format(args);
            let (args, as_of) = match args {
                [rest @ .., "as-of", time] => match parse_point(time) {
                    Ok(point) => (rest, Some(point)),
                    Err(_) => return ParseOutcome::Err(format!("peek: invalid as-of time {time:?}")),
                },
                _ => (args, None),
            };
            match args {
                [name] => ParseOutcome::Cmd(Cmd::Peek { name: canonical(name), key: None, as_of, format }),
                [name, key] => ParseOutcome::Cmd(Cmd::Peek { name: canonical(name), key: Some((*key).to_string()), as_of, format }),
                _ => ParseOutcome::Err("peek: expected `<name> [key] [as-of <time>] [as columns|corgi]`".into()),
            }
        }
        "tail" => match read_format(args) {
            ([name], format) => ParseOutcome::Cmd(Cmd::Tail { name: canonical(name), format }),
            _ => ParseOutcome::Err("tail: expected `<name> [as columns|corgi]`".into()),
        },
        "stop" => match args {
            [rid] => ParseOutcome::Cmd(Cmd::Stop {
                tail_reqid: (*rid).to_string(),
            }),
            _ => ParseOutcome::Err("stop: expected `<tail-reqid>`".into()),
        },
        "trim" => match args {
            [trace, time] => match read_floor(time) {
                Ok(frontier) => ParseOutcome::Cmd(Cmd::Trim { trace: canonical(trace), frontier }),
                Err(error) => ParseOutcome::Err(format!("trim: {error}")),
            },
            _ => ParseOutcome::Err("trim: expected `<trace> <frontier>`".into()),
        },
        "spin" => match args {
            [] => ParseOutcome::Cmd(Cmd::Spin),
            _ => ParseOutcome::Err("spin: expected no arguments".into()),
        },
        "diag" if args.is_empty() => ParseOutcome::Cmd(Cmd::SampleDiagnostics),
        "exit" => ParseOutcome::Cmd(Cmd::Exit),
        other => ParseOutcome::Err(format!("unknown command {:?}", other)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frontier_checks_every_coordinate_before_minimizing() {
        assert!(write_frontier("[[0,9223372036854775807],[1,0]]").is_ok());
        assert!(write_frontier("[[0,0],[1,9223372036854775808]]").is_err());
    }

    fn queue_load(load: Cmd, catalog: &Catalog) -> interactive::scope_ir::Program {
        let (tx, rx) = std::sync::mpsc::channel();
        let request = Request {
            reqid: "load".into(), kind: prepare(load), connection_id: 0,
            resp: std::sync::mpsc::channel().0,
        };
        catalog.enqueue(ControlEvent::Request(request), &tx).unwrap();
        let ControlEvent::Request(queued) = rx.recv().unwrap() else { panic!() };
        let Ok(PreparedCommand::Server(ServerCommand::Install { program, .. })) = queued.kind else { panic!() };
        program
    }

    #[test]
    fn queued_reload_survives_the_preceding_drop() {
        let catalog = Catalog::default();
        let load = |label| Cmd::Load {
            width: 1, id_hint: "p".into(), bindings: BTreeMap::new(), explain: None,
            program: format!(r#"input {label} as rows : (int, ()); output out = rows;"#),
        };
        let queue_drop = || {
            let request = Request {
                reqid: "drop".into(), kind: prepare(Cmd::Drop { name: "p".into() }), connection_id: 0,
                resp: std::sync::mpsc::channel().0,
            };
            let (tx, _rx) = std::sync::mpsc::channel();
            catalog.enqueue(ControlEvent::Request(request), &tx).unwrap();
        };
        queue_load(load(0), &catalog);
        queue_load(load(1), &catalog);
        catalog.completed("p", true);
        catalog.completed("p", false);
        assert!(catalog.shape("p", &InputId::Number(0)).is_ok());
        queue_drop();
        queue_load(load(1), &catalog);
        catalog.completed("p", true);
        catalog.completed("p", true);
        assert!(catalog.shape("p", &InputId::Number(1)).is_ok());
        queue_drop();
        // A drop can be refused while a tail is active.
        catalog.completed("p", false);
        assert!(catalog.shape("p", &InputId::Number(1)).is_ok());
        queue_drop();
        catalog.completed("p", true);
        let programs = catalog.programs.lock().unwrap();
        assert!(programs.installed.is_empty() && programs.pending.is_empty());
    }

    #[test]
    fn completed_drops_and_refused_loads_leave_no_catalog_entries() {
        timely::execute_directly(|worker| {
            let catalog = Catalog::default();
            let (tx, rx) = std::sync::mpsc::channel();
            let (resp, replies) = std::sync::mpsc::channel();
            let send = |cmd| {
                let request = Request {
                    reqid: "test".into(), kind: Ok(prepare(cmd).unwrap()),
                    connection_id: 0, resp: resp.clone(),
                };
                catalog.enqueue(ControlEvent::Request(request), &tx).unwrap();
            };
            for i in 0..32 {
                let name = format!("p{i}");
                send(Cmd::Load {
                    width: 1, id_hint: name.clone(), bindings: BTreeMap::new(), explain: None,
                    program: r#"input 0 as rows : (int, ()); output out = rows;"#.into(),
                });
                send(Cmd::Drop { name });
            }
            send(Cmd::Load {
                width: 1, id_hint: "bad".into(), explain: None,
                bindings: [("0".into(), "missing::trace".into())].into(),
                program: r#"input 0 as rows : (int, ()); output out = rows;"#.into(),
            });
            drop(tx);
            crate::control_loop::run_worker(worker, Some(rx), &catalog);
            for _ in 0..64 {
                assert!(matches!(replies.try_recv(), Ok(Out::Line(line)) if line.starts_with("test ok ")));
            }
            assert!(matches!(replies.try_recv(), Ok(Out::Line(line)) if line.contains("unknown trace")));
            let programs = catalog.programs.lock().unwrap();
            assert!(programs.installed.is_empty() && programs.pending.is_empty());
        });
    }

    /// A parser with `world` installed, whose inputs are fed below.
    fn world() -> LineParser {
        let program = r#"
            enum T = A int | B int | C (int, int);
            input 0 as rows : ((int, int), ());
            output pairs = rows;
            input 1 as rows1 : ((int, int), (int, int));
            output both = rows1;
            input 2 as rows2 : ((), T);
            output tagged = rows2;
            input 3 as rows3 : ((int), (int));
            output ones = rows3;
        "#;
        let catalog = Catalog::default();
        let load = Cmd::Load { width: 1, id_hint: "world".into(), bindings: BTreeMap::new(), program: program.into(), explain: None };
        queue_load(load, &catalog);
        catalog.completed("world", true);
        LineParser::new(catalog)
    }

    fn feed_all(p: &mut LineParser, lines: &[&str]) -> Vec<(ReqId, Result<Cmd, String>)> {
        let mut out = Vec::new();
        for l in lines {
            if let Some(r) = p.feed(l) {
                out.push(r);
            }
        }
        out
    }

    /// A `feed … frame` header and its bytes are one command: the columns, checked against the
    /// input's declared shapes. A frame of other shapes, cut short, too large, or for an input with
    /// no shapes is refused, and the bytes of the last two are read past, not kept.
    #[test]
    fn framed_feeds_are_columns_at_the_input_shapes() {
        let mut p = world();
        let mut rows = p.catalog.decoder("world", &InputId::Number(0)).unwrap();
        rows.push("tuple(1,2)", None, 1).unwrap();
        rows.push("tuple(3,-4)", None, 2).unwrap();
        let columns = rows.finish();
        let bytes = interactive::runtime::frame::encode(&columns, &[]);
        assert!(p.feed(&format!("r1 feed world 0 time=now frame {}", bytes.len())).is_none());
        assert_eq!(p.frame_bytes(), Some((bytes.len(), true)));
        match p.frame(&bytes) {
            Some((reqid, Ok(Cmd::FeedColumns { prog, input, columns: got, time: None }))) => {
                assert_eq!((reqid.as_str(), prog.as_str(), input), ("r1", "world", InputId::Number(0)));
                assert_eq!(got, columns);
            }
            other => panic!("unexpected parse: {other:?}"),
        }
        assert!(p.frame_bytes().is_none(), "the frame is complete");
        assert!(p.feed(&format!("r2 feed world 1 time=now frame {}", bytes.len())).is_none());
        assert!(matches!(p.frame(&bytes), Some((_, Err(e))) if e.contains("shape")));
        assert!(p.feed(&format!("r3 feed world 0 time=now frame {}", bytes.len())).is_none());
        assert!(matches!(p.frame(&bytes[..bytes.len() - 8]), Some((_, Err(_)))), "cut short");
        assert!(p.feed("r4 feed world 0 time=now frame 999999999999").is_none());
        assert_eq!(p.frame_bytes(), Some((999999999999, false)));
        assert!(matches!(p.frame(&[]), Some((_, Err(e))) if e.contains("exceeds")));
        assert!(p.feed("r5 feed world 9 time=now frame 64").is_none());
        assert_eq!(p.frame_bytes(), Some((64, false)));
        assert!(matches!(p.frame(&[]), Some((_, Err(_)))));
        assert!(p.feed("r6 feed world x time=now frame 64").is_none(), "a bad input index still reads past its bytes");
        assert_eq!(p.frame_bytes(), Some((64, false)));
        assert!(matches!(p.frame(&[]), Some((_, Err(_)))));
        assert!(matches!(feed_all(&mut p, &["r7 feed world 0 time=now frame x"])[..], [(_, Err(_))]));
    }

    /// The commands between `open` and `shut` are one command, on the reqid of the `open`. A
    /// group holding a malformed command, a command other than feed, seal, trim and spin, or
    /// another `open` is refused whole at its `shut`; nothing in it is answered on its own.
    #[test]
    fn groups_gather_into_one_command() {
        let mut p = world();
        let mut rows = p.catalog.decoder("world", &InputId::Number(0)).unwrap();
        rows.push("tuple(1,2)", None, 1).unwrap();
        let bytes = interactive::runtime::frame::encode(&rows.finish(), &[]);
        let header = format!("feed world 0 time=now frame {}", bytes.len());
        let lines = ["g open", "m1 feed world 0 1,2 time=3", "feed world 0 time=4 begin", "1,2", "end-feed", &header];
        assert!(feed_all(&mut p, &lines).is_empty());
        assert!(p.frame(&bytes).is_none(), "a frame joins the group");
        match &feed_all(&mut p, &["seal world 0 5", "trim world::pairs 4", "spin", "g shut"])[..] {
            [(reqid, Ok(Cmd::Group { members }))] => {
                assert_eq!(reqid, "g");
                assert!(matches!(&members[..], [Cmd::Feed { .. }, Cmd::FeedColumns { .. }, Cmd::FeedColumns { .. },
                    Cmd::Seal { .. }, Cmd::Trim { .. }, Cmd::Spin]), "{members:?}");
            }
            other => panic!("unexpected parse: {other:?}"),
        }
        // A `shut` may repeat the reqid of its `open`, and a group may be empty.
        assert!(matches!(&feed_all(&mut p, &["h open", "h shut"])[..], [(r, Ok(Cmd::Group { members }))] if r == "h" && members.is_empty()));
        // Each refused whole at its `shut`; the session reads on.
        for (group, error) in [
            (&["g open", "seal world 0 5", "feed world 0 time=4 begin", "1,2,3", "end-feed", "spin", "shut"][..], "command 2: feed row 1"),
            (&["g open", "seal world 0 5", "peek world::pairs", "shut"][..], "command 2: a group holds only"),
            (&["g open", "load x begin", "spin", "x end-load", "shut"][..], "command 1: a group holds only"),
            (&["g open", "open", "shut"][..], "command 1: a group cannot open inside another"),
            (&["g open extra", "spin", "shut"][..], "open: expected no arguments"),
            (&["g open", "spin", "k shut"][..], "is not the group"),
            (&["shut"][..], "no group is open"),
        ] {
            match &feed_all(&mut p, group)[..] {
                [(_, Err(e))] => assert!(e.contains(error), "{group:?}: {e}"),
                other => panic!("{group:?}: unexpected parse: {other:?}"),
            }
        }
        assert!(matches!(feed_all(&mut p, &["spin"])[..], [(_, Ok(Cmd::Spin))]));
    }

    #[test]
    fn diagnostics_have_their_own_command() {
        let mut p = world();
        assert!(matches!(p.feed("diag"), Some((_, Ok(Cmd::SampleDiagnostics)))));
        for command in ["r tick", "r tick 3", "r tick diagnostics", "r diag extra"] {
            assert!(matches!(p.feed(command), Some((_, Err(_)))), "{command}");
        }
    }

    #[test]
    fn feeds_require_a_shared_time_or_per_row_times() {
        let mut p = world();
        let records = feed_all(&mut p, &[
            "r1 feed world 0 1,2",
            "r2 feed world 0 begin", "1,2", "2,3 time=2", "end-feed",
            "r3 feed world 0 begin", "1,2 time=2", "2,3", "end-feed",
            "r4 feed world 0 from rows.txt", "r5 list",
        ]);
        assert_eq!(records.len(), 5);
        assert!(records[0].1.as_ref().unwrap_err().contains("requires time=T"));
        assert!(records[1].1.as_ref().unwrap_err().contains("row 1"));
        assert!(records[2].1.as_ref().unwrap_err().contains("row 2"));
        assert!(records[3].1.as_ref().unwrap_err().contains("requires time=T or time=now"));
        assert!(matches!(records[4].1, Ok(Cmd::List)));

        let mut rows = p.catalog.decoder("world", &InputId::Number(0)).unwrap();
        rows.push("tuple(1,2)", None, 1).unwrap();
        let bytes = interactive::runtime::frame::encode(&rows.finish(), &[]);
        assert!(p.feed(&format!("r6 feed world 0 frame {}", bytes.len())).is_none());
        assert!(p.frame(&bytes).unwrap().1.unwrap_err().contains("without time lanes"));
        assert!(matches!(p.feed("r7 list"), Some((_, Ok(Cmd::List)))));
    }

    /// A frame with a time lane, as a binary tail sends, is a timed batch: its updates, each at its own
    /// time. The frame's shapes are checked as any feed's.
    #[test]
    fn framed_feeds_with_times_preserve_row_times() {
        let mut p = world();
        let mut rows = p.catalog.decoder("world", &InputId::Number(0)).unwrap();
        rows.push("tuple(1,2)", None, 1).unwrap();
        rows.push("tuple(3,-4)", None, 2).unwrap();
        let columns = rows.finish();
        let bytes = interactive::runtime::frame::encode(&columns, &[vec![5, 9]]);
        assert!(p.feed(&format!("r1 feed world 0 frame {}", bytes.len())).is_none());
        match p.frame(&bytes) {
            Some((reqid, Ok(Cmd::FeedTimed { prog, input, columns: got, times }))) => {
                assert_eq!((reqid.as_str(), prog.as_str(), input), ("r1", "world", InputId::Number(0)));
                assert_eq!((got, times), (columns, vec![vec![5, 9]]));
            }
            other => panic!("unexpected parse: {other:?}"),
        }
        assert!(p.feed(&format!("r2 feed world 1 frame {}", bytes.len())).is_none());
        assert!(matches!(p.frame(&bytes), Some((_, Err(e))) if e.contains("shape")));
    }

    /// A command finds a name by any equivalent spelling: here `é` as two characters.
    #[test]
    fn commands_read_names_as_programs_do() {
        let mut p = LineParser::new(Catalog::default());
        let got = feed_all(&mut p, &[
            "load e\u{301} begin", "input a as rows : (int, ()); output r = rows;", "e\u{301} end-load",
            "seal e\u{301} e\u{301} 3", "seal e\u{301}::e\u{301} 3", "peek e\u{301}::e\u{301} \"e\u{301}\"",
            "tail e\u{301}::e\u{301}", "trim e\u{301}::e\u{301} 3", "drop e\u{301}", "drop e\u{301}-1",
        ]);
        assert!(matches!(&got[0].1, Ok(Cmd::Load { id_hint, .. }) if id_hint == "\u{e9}"), "{got:?}");
        for seal in &got[1..3] {
            assert!(matches!(&seal.1, Ok(Cmd::Seal { prog, input: InputId::Name(name), .. }) if prog == "\u{e9}" && name == "\u{e9}"), "{seal:?}");
        }
        // one input bound twice is refused, however its label is spelled
        for (one, two, label) in [("\u{e9}", "e\u{301}", "e\u{301}"), ("0", "00", "00")] {
            let load = LineParser::new(Catalog::default()).feed(&format!("load p {one}=q::a {two}=q::b begin"));
            assert!(matches!(&load, Some((_, Err(e))) if *e == format!("load: duplicate binding for {label:?}")), "{load:?}");
        }
        // the key is data, and stays as it was written
        assert!(matches!(&got[3].1, Ok(Cmd::Peek { name, key: Some(key), .. }) if name == "\u{e9}::\u{e9}" && key == "\"e\u{301}\""), "{:?}", got[3]);
        assert!(matches!(&got[4].1, Ok(Cmd::Tail { name, .. }) if name == "\u{e9}::\u{e9}"), "{:?}", got[4]);
        assert!(matches!(&got[5].1, Ok(Cmd::Trim { trace, .. }) if trace == "\u{e9}::\u{e9}"), "{:?}", got[5]);
        assert!(matches!(&got[6].1, Ok(Cmd::Drop { name }) if name == "\u{e9}"), "{:?}", got[6]);
        assert!(matches!(&got[7].1, Ok(Cmd::Drop { name }) if name == "e\u{301}-1"), "a program's name may be no name: {:?}", got[7]);
    }

    /// A named or numbered input can be sealed after an ordinary load.
    #[test]
    fn loads_and_seals_parse() {
        let mut p = LineParser::new(Catalog::default());
        let got = feed_all(&mut p, &[
            "r1 load p e=other::rows begin", "input 0 as rows : ((int), ()); output r = rows;", "r1 end-load",
            "r2 seal p 0 7", "r3 seal p::rows 12", "seal p rows 3",
            "r5 seal p 0", "r6 seal p 0 soon", "r7 seal p 0 -1",
        ]);
        assert!(matches!(&got[0].1, Ok(Cmd::Load { bindings, .. }) if bindings.len() == 1));
        assert!(matches!(&got[1].1, Ok(Cmd::Seal { prog, input: InputId::Number(0), frontier }) if prog == "p" && frontier == &Antichain::from_elem(host_time(7))));
        assert!(matches!(&got[2].1, Ok(Cmd::Seal { prog, input: InputId::Name(name), frontier }) if prog == "p" && name == "rows" && frontier == &Antichain::from_elem(host_time(12))));
        assert!(matches!(&got[3].1, Ok(Cmd::Seal { input: InputId::Name(name), frontier, .. }) if name == "rows" && frontier == &Antichain::from_elem(host_time(3))), "a bare command gets a reqid");
        assert!(matches!(&got[4].1, Err(e) if e.contains("expected")));
        assert!(matches!(&got[5].1, Err(e) if e.contains("invalid point")));
        assert!(matches!(&got[6].1, Err(e) if e.contains("invalid point")));
    }

    #[test]
    fn feed_from_sources_rows_server_side() {
        let mut p = LineParser::new(Catalog::default());
        let out = feed_all(&mut p, &["r1 feed world 0 time=now from edges.txt\n"]);
        match &out[..] {
            [(reqid, Ok(Cmd::Source { prog, input, source, diff: 1, time: None }))] => {
                assert_eq!(reqid.as_str(), "r1");
                assert_eq!((prog.as_str(), input.clone(), source.as_str()), ("world", InputId::Number(0), "edges.txt"));
            }
            other => panic!("unexpected parse: {other:?}"),
        }
        let out = feed_all(&mut p, &["r3 feed bank 0 time=now from retire diff=-1\n"]);
        assert!(
            matches!(&out[..], [(_, Ok(Cmd::Source { source, diff: -1, .. }))] if source == "retire"),
            "a trace feed carries its scale: {out:?}"
        );
        let out = feed_all(&mut p, &["r4 feed bank 0 time=now from retire diff=nope\n"]);
        assert!(matches!(&out[..], [(_, Err(_))]), "a bad diff must be rejected: {out:?}");
        let out = feed_all(&mut p, &["r2 feed world x time=now from edges.txt\n"]);
        assert!(matches!(&out[..], [(_, Ok(Cmd::Source { input: InputId::Name(name), .. }))] if name == "x"), "the workers resolve an input's name: {out:?}");
    }

    #[test]
    fn simple_commands() {
        let mut p = LineParser::new(Catalog::default());
        let got = feed_all(
            &mut p,
            &["r0 list", "r1 spin", "r2 drop 3", "r3 peek foo"],
        );
        assert_eq!(got.len(), 4);
        assert!(matches!(got[0].1, Ok(Cmd::List)));
        assert!(matches!(got[1].1, Ok(Cmd::Spin)));
        assert!(matches!(got[2].1, Ok(Cmd::Drop { ref name }) if name == "3"));
        assert!(matches!(got[3].1, Ok(Cmd::Peek { ref name, key: None, as_of: None, format: ReadFormat::Rows }) if name == "foo"));
    }

    #[test]
    fn plan_is_read_only_and_uses_load_framing() {
        let mut p = LineParser::with_cap(256);
        let got = feed_all(&mut p, &[
            "r0 plan preview begin", "input 0 as rows : (int, ()); output out = rows;", "r0 end-plan",
        ]);
        let [(_, Ok(Cmd::Plan { name, program, width, .. }))] = &got[..] else { panic!("expected Plan: {got:?}") };
        assert_eq!(name, "preview");
        let prepared = prepare(Cmd::Plan { name: name.clone(), program: program.clone(), width: *width, bindings: BTreeMap::new() }).unwrap();
        assert!(matches!(prepared, PreparedCommand::Plan { width: 1, .. }));
        assert!(p.catalog.shape("preview", &InputId::Number(0)).is_err());
        let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../tests/plan_pairs/cases/as_of_shared.ddp");
        assert!(matches!(p.feed(&format!("plan p from {path} width=2")), Some((_, Ok(Cmd::Plan { width: 2, .. })))));
        assert!(matches!(p.feed("plan p --typo begin"), Some((_, Err(e))) if e.starts_with("plan: expected")));
        assert!(matches!(p.feed("plan p from /nonexistent/plan.ddp"), Some((_, Err(e))) if e.starts_with("plan: cannot read")));
        for option in ["explain", "explain=debug"] {
            assert!(matches!(p.feed(&format!("plan p {option} begin")), Some((_, Err(e))) if e.contains("only available on load")));
        }
        assert!(p.feed("plan p explain=prod::rows begin").is_none());
        assert!(matches!(p.feed("p end-plan"), Some((_, Ok(Cmd::Plan { bindings, .. }))) if bindings["explain"] == "prod::rows"));
        let mut p = LineParser::with_cap(8);
        assert!(p.feed("plan p begin").is_none());
        assert!(p.feed("input 0 as rows : (int, int); output out = rows;").is_none());
        assert!(matches!(p.feed("p end-plan"), Some((_, Err(e))) if e.starts_with("plan: program body exceeds")));
        assert!(matches!(p.feed("list"), Some((_, Ok(Cmd::List)))));
    }

    #[test]
    fn explain_reports_the_original_time_error() {
        let load = Cmd::Load {
            id_hint: "p".into(), width: 1, bindings: BTreeMap::new(), explain: Some(false),
            program: "input 0 as rows : (int, int); output out = rows | delay((_, _) -> 5);".into(),
        };
        let error = prepare(load).unwrap_err();
        assert!(error.contains("one-coordinate time tuple"), "{error}");
    }

    #[test]
    fn multiline_load() {
        let mut p = LineParser::new(Catalog::default());
        let got = feed_all(
            &mut p,
            &[
                "r0 load gen edges=graph::edges begin",
                "input edges : (int, int);",
                "output reach = edges;",
                "r0 end-load",
            ],
        );
        assert_eq!(got.len(), 1);
        match &got[0].1 {
            Ok(Cmd::Load {
                id_hint,
                width,
                bindings,
                program,
                explain,
            }) => {
                assert_eq!(*width, 1);
                assert_eq!(id_hint, "gen");
                assert_eq!(
                    bindings.get("edges").map(String::as_str),
                    Some("graph::edges")
                );
                assert!(program.contains("input edges "));
                assert!(program.contains("output reach"));
                assert!(explain.is_none());
            }
            _ => panic!("expected Load, got {:?}", got[0].1),
        }
    }

    #[test]
    fn load_is_lowered_before_worker_admission() {
        let mut p = LineParser::new(Catalog::default());
        assert!(p.feed("r0 load world begin").is_none());
        assert!(p.feed("input 0 as fed : (int, int);").is_none());
        assert!(p.feed("output rows = fed;").is_none());
        let (_, parsed) = p.feed("r0 end-load").expect("load is complete");
        let prepared = prepare(parsed.expect("protocol parse succeeds"))
            .expect("DDIR parsing and lowering succeed");
        match prepared {
            PreparedCommand::Server(ServerCommand::Install { name, program }) => {
                assert_eq!(program.root_width(), 1);
                assert_eq!(name, "world");
                assert_eq!(program.root.exports[0].name, "rows");
            }
            other => panic!("expected prepared install, got {other:?}"),
        }
    }

    #[test]
    fn load_from_file_reads_the_program_here() {
        let dir = std::env::temp_dir().join(format!("ddir-load-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let ddp = dir.join("p.ddp");
        std::fs::write(&ddp, "input 0 as rows : (int, int); output r = rows;\n").unwrap();
        let ddp2 = dir.join("q.ddp");
        std::fs::write(&ddp2, "input 0 as rows : (int, int); output s = rows;\n").unwrap();
        let mut p = LineParser::new(Catalog::default());
        let got = feed_all(&mut p, &[
            &format!("r1 load p from {} explain=debug e=graph::edges\n", ddp.display()),
            &format!("r2 load q from {}\n", ddp2.display()),
            "r3 load p from /nonexistent/p.ddp\n",
            "r4 load p --explain begin\n",
            &format!("r5 load p from {} explain\n", ddp.display()),
        ]);
        match &got[0].1 {
            Ok(Cmd::Load { id_hint, bindings, program, explain, width: 1 }) => {
                assert_eq!(id_hint, "p");
                assert_eq!(program, "input 0 as rows : (int, int); output r = rows;\n");
                assert_eq!(*explain, Some(true));
                assert_eq!(bindings.get("e").map(String::as_str), Some("graph::edges"));
            }
            other => panic!("unexpected {other:?}"),
        }
        assert!(matches!(&got[1].1, Ok(Cmd::Load { explain: None, .. })));
        assert!(matches!(&got[2].1, Err(e) if e.starts_with("load: cannot read")));
        assert!(matches!(&got[3].1, Err(e) if e.contains("`explain`")));
        assert!(matches!(&got[4].1, Ok(Cmd::Load { explain: Some(false), .. })));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn peek_and_tail_take_a_key_and_a_format() {
        let mut p = LineParser::new(Catalog::default());
        let got = feed_all(&mut p, &[
            "r1 peek t 2,3\n", "r2 peek t\n", "r3 peek t 2,3 as corgi\n", "r4 peek t as corgi\n", "r5 peek t 1 2\n",
            "r6 tail t\n", "r7 tail t as corgi\n", "r8 tail t as rows\n",
            "r9 peek t as columns\n", "r10 tail t as columns\n",
        ]);
        let peek = |i: usize| match &got[i].1 { Ok(Cmd::Peek { key, format, .. }) => Some((key.clone(), *format)), _ => None };
        assert_eq!(peek(0), Some((Some("2,3".into()), ReadFormat::Rows)));
        assert_eq!(peek(1), Some((None, ReadFormat::Rows)));
        assert_eq!(peek(2), Some((Some("2,3".into()), ReadFormat::Corgi)));
        assert_eq!(peek(3), Some((None, ReadFormat::Corgi)));
        assert!(got[4].1.is_err());
        assert!(matches!(&got[5].1, Ok(Cmd::Tail { format: ReadFormat::Rows, .. })));
        assert!(matches!(&got[6].1, Ok(Cmd::Tail { format: ReadFormat::Corgi, .. })));
        assert!(got[7].1.is_err());
        assert_eq!(peek(8), Some((None, ReadFormat::Columns)));
        assert!(matches!(&got[9].1, Ok(Cmd::Tail { format: ReadFormat::Columns, .. })));
    }

    #[test]
    fn auto_reqid_for_bare_command() {
        let mut p = LineParser::new(Catalog::default());
        let got = feed_all(&mut p, &["list", "spin", "rA peek foo", "exit"]);
        assert_eq!(got.len(), 4);
        // Bare commands get auto-minted reqids; mixed-in explicit reqids
        // pass through unchanged.
        assert_eq!(got[0].0, "_1"); // list
        assert!(matches!(got[0].1, Ok(Cmd::List)));
        assert_eq!(got[1].0, "_2"); // spin
        assert!(matches!(got[1].1, Ok(Cmd::Spin)));
        assert_eq!(got[2].0, "rA"); // explicit reqid preserved
        assert!(matches!(got[2].1, Ok(Cmd::Peek { ref name, key: None, as_of: None, format: ReadFormat::Rows }) if name == "foo"));
        assert_eq!(got[3].0, "_3"); // exit
        assert!(matches!(got[3].1, Ok(Cmd::Exit)));
    }

    #[test]
    fn feed_cmd() {
        let mut p = world();
        let got = feed_all(
            &mut p,
            &[
                "r0 feed world 0 time=now 1,2",
                "r1 feed world 1 3,4 val=7,8 time=5 diff=-1",
                "r2 feed world 2 time=now _ val=inject(2,tuple(3,4))",
                "r3 feed world zero time=now 1,2",     // bad input index
                "r4 feed world 0 time=now 1,2 wat=7",  // unknown argument
                "r5 feed world 0 time=now tuple(1,",   // malformed value
                "r6 feed world 0 time=now 1,2 val=3",  // a value where the input has unit
                "r7 feed world 9 time=now 1,2",        // an input the program does not have
                "r8 feed nowhere 0 time=now 1,2",      // a program never loaded
                "r9 feed world 0 time=now tuple(1,2)",
            ],
        );
        assert_eq!(got.len(), 10);
        let Ok(Cmd::Feed { columns: wrapped, .. }) = &got[9].1 else { panic!("expected Feed, got {:?}", got[9].1) };
        match &got[0].1 {
            Ok(Cmd::Feed { prog, input, columns, time }) => {
                assert_eq!((prog.as_str(), input.clone(), time.as_ref()), ("world", InputId::Number(0), None));
                assert_eq!((&columns.keys, columns.diffs.ints().as_ref()), (&wrapped.keys, &[1i64][..]));
            }
            other => panic!("expected Feed, got {:?}", other),
        }
        match &got[1].1 {
            Ok(Cmd::Feed { time, columns, .. }) => {
                assert_eq!(*time, Some(host_time(5)));
                assert_eq!(columns.diffs.ints().as_ref(), &[-1]);
            }
            other => panic!("expected Feed, got {:?}", other),
        }
        assert!(matches!(&got[2].1, Ok(Cmd::Feed { columns, .. }) if columns.len() == 1));
        assert!(got[3].1.is_err());
        assert!(got[4].1.is_err());
        assert!(got[5].1.as_ref().is_err_and(|e| e.starts_with("feed: key \"tuple(1,\"")));
        assert!(got[6].1.as_ref().is_err_and(|e| e.starts_with("feed: val \"3\"")));
        assert_eq!(got[7].1.as_ref().unwrap_err(), r#"feed: program "world" has no input 9"#);
        assert_eq!(got[8].1.as_ref().unwrap_err(), r#"feed: no program "nowhere""#);
    }

    #[test]
    fn framed_feed_becomes_one_typed_command() {
        let mut p = world();
        assert!(p.feed("r0 feed world 3 time=now begin").is_none());
        assert!(p.awaiting_body());
        assert!(p.feed("# rows use the enclosing command's epoch").is_none());
        assert!(p.feed("1 val=10").is_none());
        assert!(p.feed("2 val=-20 diff=-1").is_none());
        let (reqid, parsed) = p.feed("r0 end-feed").expect("feed is complete");
        assert_eq!(reqid, "r0");
        assert!(!p.awaiting_body());

        let prepared = prepare(parsed.expect("protocol parse succeeds")).unwrap();
        let PreparedCommand::Server(ServerCommand::FeedBatch {
            prog,
            input,
            columns, times: FeedTimes::Shared(None),
        }) = prepared
        else {
            panic!("expected prepared columnar feed, got {prepared:?}");
        };
        assert_eq!((prog.as_str(), input), ("world", InputId::Number(3)));
        assert_eq!(columns.diffs.ints().as_ref(), &[1, -1]);
        // The same rows, written out in full.
        let wrapped = feed_all(&mut p, &["r1 feed world 3 time=now begin", "tuple(1) val=tuple(10)", "tuple(2) val=tuple(-20) diff=-1", "end-feed"]);
        let [(_, Ok(Cmd::FeedColumns { columns: wrapped, .. }))] = &wrapped[..] else { panic!("expected a feed, got {wrapped:?}") };
        assert_eq!((&columns.keys, &columns.vals), (&wrapped.keys, &wrapped.vals));
    }

    /// A row that is not of the input's shapes refuses the whole feed, naming the row.
    #[test]
    fn framed_feed_refuses_a_misfit_row() {
        let mut p = world();
        let got = feed_all(&mut p, &["r0 feed world 3 time=now begin", "1 val=10", "2 val=inject(0,3)", "3 val=30", "r0 end-feed"]);
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].1.as_ref().unwrap_err(), r#"feed row 2: val "inject(0,3)": expected `tuple(` at byte 0, found `inject(0,3)`"#);
        let elsewhere = feed_all(&mut p, &["r1 feed elsewhere 0 time=now begin", "1 val=10", "end-feed"]);
        assert_eq!(elsewhere[0].1.as_ref().unwrap_err(), r#"feed: no program "elsewhere""#);
    }

    #[test]
    fn malformed_framed_feed_is_rejected_atomically() {
        let mut p = world();
        assert!(p.feed("r0 feed world 3 time=now begin").is_none());
        assert!(p.feed("1 val=10").is_none());
        assert!(p.feed("2 val=9 time=3").is_none());
        // Once poisoned, otherwise command-looking lines are body and cannot
        // leak a partial batch or desynchronize the protocol.
        assert!(p.feed("r1 list").is_none());
        let (reqid, result) = p.feed("end-feed").expect("bare terminator works");
        assert_eq!(reqid, "r0");
        assert!(result
            .as_ref()
            .is_err_and(|error| error.contains("time= supplied twice") || error.contains("time= already supplied")));
        assert!(matches!(p.feed("r2 list"), Some((_, Ok(Cmd::List)))));
    }

    #[test]
    fn oversized_framed_feed_is_rejected_cleanly() {
        let mut p = LineParser { max_feed_bytes: 32, ..world() };
        assert!(p.feed("r0 feed world 3 time=now begin").is_none());
        for key in 0..16 {
            assert!(p.feed(&format!("{key} val={key}")).is_none());
        }
        let (reqid, result) = p.feed("r0 end-feed").expect("feed is complete");
        assert_eq!(reqid, "r0");
        assert!(result
            .as_ref()
            .is_err_and(|error| error.contains("exceeds 32 bytes")));
        assert!(matches!(p.feed("r1 list"), Some((_, Ok(Cmd::List)))));
    }

    #[test]
    fn oversized_load_is_rejected_cleanly() {
        let mut p = LineParser::with_cap(64);
        assert!(p.feed("r0 load big begin").is_none());
        // Push well past the cap; every body line is swallowed, none parse
        // as commands, and the terminator reports one clean error.
        for _ in 0..16 {
            assert!(p.feed("input 0 as x : (int, int); -- padding padding padding").is_none());
        }
        let got = p.feed("r0 end-load").expect("end-load completes the upload");
        assert_eq!(got.0, "r0");
        assert!(got.1.as_ref().is_err_and(|e| e.contains("exceeds 64 bytes")));
        // The parser is usable again afterwards.
        assert!(matches!(p.feed("r1 list"), Some((_, Ok(Cmd::List)))));
    }

    #[test]
    fn drop_by_id_or_name() {
        let mut p = LineParser::new(Catalog::default());
        let got = feed_all(
            &mut p,
            &[
                "r0 drop 3",
                "r1 drop my_reach",
                "r2 drop", // missing arg → err
            ],
        );
        assert_eq!(got.len(), 3);
        assert!(matches!(got[0].1, Ok(Cmd::Drop { ref name }) if name == "3"));
        assert!(matches!(got[1].1, Ok(Cmd::Drop { ref name }) if name == "my_reach"));
        assert!(matches!(got[2].1, Err(_)));
    }

    /// An input is fed or bound by its label, not by the `let` it is bound to, and the program and
    /// the input may be written apart or as `<prog>::<in>`. A number finds no named input.
    /// The catalog reads a fed row at the named input's shapes, and the workers resolve the name.
    #[test]
    fn inputs_are_fed_by_name() {
        let catalog = Catalog::default();
        let program = "input edges as e : ((int), (int));\ninput roots as r : ((int), ());\noutput reach = r | join(e, (_, ((), d)) -> (d, ()));";
        let load = Cmd::Load { width: 1, id_hint: "g".into(), bindings: BTreeMap::new(), program: program.into(), explain: None };
        queue_load(load, &catalog);
        catalog.completed("g", true);
        let mut p = LineParser::new(catalog);
        let got = feed_all(&mut p, &["r0 feed g roots time=0 1", "r1 feed g::edges time=0 1 val=2", "r2 feed g 1 time=0 1", "r3 feed g::e time=0 1"]);
        let named = |input: &InputId, name: &str| *input == InputId::Name(name.into());
        assert!(matches!(&got[0].1, Ok(Cmd::Feed { prog, input, .. }) if prog == "g" && named(input, "roots")), "{:?}", got[0]);
        assert!(matches!(&got[1].1, Ok(Cmd::Feed { prog, input, .. }) if prog == "g" && named(input, "edges")), "{:?}", got[1]);
        assert!(matches!(&got[2].1, Err(e) if e.contains("no input 1")), "{:?}", got[2]);
        assert!(matches!(&got[3].1, Err(e) if e.contains("no input named \"e\"")), "{:?}", got[3]);
    }

    /// A load binds an input to a published trace: the input reads it, and is no
    /// longer fed. A binding that names no input is refused.
    #[test]
    fn loads_bind_inputs_to_traces() {
        let catalog = Catalog::default();
        let text = "input edges : ((int), (int));\ninput roots : ((int), ());\noutput hop = roots | join(edges, (_, ((), d)) -> ((d), ()));";
        let bindings: BTreeMap<String, String> = [("edges".to_string(), "g::edges".to_string())].into();
        let load = Cmd::Load { width: 1, id_hint: "q".into(), bindings, program: text.into(), explain: None };
        let program = queue_load(load, &catalog);
        catalog.completed("q", true);
        let edges = program.root.imports.iter().find(|i| i.name == "edges").expect("an import named edges");
        assert_eq!(edges.from, Source::Trace("g::edges".into()));
        assert!(edges.shape.is_some(), "the input's declared shape is checked against the trace's");
        let mut p = LineParser::new(catalog);
        let got = feed_all(&mut p, &["r0 feed q roots time=now 1", "r1 feed q edges time=now 1 val=2"]);
        assert!(matches!(&got[0].1, Ok(Cmd::Feed { input: InputId::Name(name), .. }) if name == "roots"), "{:?}", got[0]);
        assert!(matches!(&got[1].1, Err(e) if e.contains("no input named \"edges\"")), "{:?}", got[1]);
        let bindings: BTreeMap<String, String> = [("paths".to_string(), "g::edges".to_string())].into();
        let load = Cmd::Load { width: 1, id_hint: "r".into(), bindings, program: text.into(), explain: None };
        assert!(matches!(prepare(load), Err(e) if e.contains("binding names no input \"paths\"")));
    }
}
