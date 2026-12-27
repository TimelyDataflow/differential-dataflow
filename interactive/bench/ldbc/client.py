"""Small, bounded TCP client for a private, real ddir_server process."""
import os
import socket
import re
import struct
import subprocess
import threading
import time


MAGIC = b'CORGIAR2'
I64_MIN = -(1 << 63)
# Plain integers (0, 1) and offsets with an explicit base (5 through 8).
INT_FORMATS = {0: 'B', 1: 'Q', 5: 'B', 6: 'H', 7: 'I', 8: 'Q'}


def term(value):
    if type(value) is int:
        return str(value)
    if isinstance(value, str):
        return 'list(' + ','.join(map(str, value.encode())) + ')'
    if isinstance(value, (tuple, list)):
        return 'tuple(' + ','.join(map(term, value)) + ')'
    raise TypeError(value)


def parse_shape(text):
    """A declared DDIR shape as the frame encoder reads it: `int` and `float` as themselves,
    `()` as `'unit'`, a tuple `(a, b)` (one field: `(a)`) as `('prod', [a, b])`, and `List(a)`
    as `('list', a)`."""
    tokens = text.replace('(', ' ( ').replace(')', ' ) ').replace(',', ' , ').split()

    def shape(at):
        token = tokens[at]
        if token in ('int', 'float'):
            return token, at + 1
        if token == 'List':
            assert tokens[at + 1] == '(', text
            element, at = shape(at + 2)
            assert tokens[at] == ')', text
            return ('list', element), at + 1
        if token == '(':
            if tokens[at + 1] == ')':
                return 'unit', at + 2
            fields, at = [], at + 1
            while True:
                field, at = shape(at)
                fields.append(field)
                if tokens[at] == ')':
                    return ('prod', fields), at + 1
                assert tokens[at] == ',', text
                at += 1
        raise ValueError(f'unsupported shape {text!r} at {token!r}')

    result, at = shape(0)
    assert at == len(tokens), text
    return result


def _encode_column(shape, values):
    """Breadth-first descriptors, then list lengths, then dense leaves."""
    header = bytearray(struct.pack('<8sQ', MAGIC, len(values)))
    controls, leaves = bytearray(), bytearray()
    queue = [(shape, values)]
    for shape, values in queue:
        n = len(values)
        if shape == 'int':
            if isinstance(values, bytes) or all(0 <= v < 256 for v in values):
                header += struct.pack('<2Q', 0, 0)
                leaves += bytes(values) + bytes(-n % 8)
            elif any(v < 0 for v in values):
                # Unsigned offsets from the signed minimum cover every i64.
                header += struct.pack('<2Qq', 0, 8, I64_MIN)
                leaves += struct.pack(f'<{n}Q', *(v - I64_MIN for v in values))
            else:
                header += struct.pack('<2Q', 0, 1)
                leaves += struct.pack(f'<{n}q', *values)
        elif shape == 'float':
            header += struct.pack('<2Q', 0, 2)
            leaves += struct.pack(f'<{n}d', *values)
        elif shape == 'unit':
            header += struct.pack('<2Q', 1, 0)
        elif shape[0] == 'prod':
            header += struct.pack('<2Q', 1, len(shape[1]))
            for i, field in enumerate(shape[1]):
                queue.append((field, [value[i] for value in values]))
        elif shape[0] == 'list':
            items = [value.encode() if isinstance(value, str) else value for value in values]
            header += struct.pack('<2Q', 2, 1)
            controls += struct.pack(f'<{n}Q', *map(len, items))
            if shape[1] == 'int' and all(isinstance(item, bytes) for item in items):
                flat = b''.join(items)
            else:
                flat = [element for item in items for element in item]
            queue.append((shape[1], flat))
        else:
            raise ValueError(f'unsupported shape {shape!r}')
    return header + controls + leaves


def declared_inputs(program):
    """The declared shapes of a program's unit-valued inputs, by index, as the client takes
    them to send frames: `input N as name : (shape, ())` becomes `{N: (parse_shape(shape), 'unit')}`."""
    return {int(n): (parse_shape(shape), 'unit')
            for n, shape in re.findall(r'input (\d+) as \w+ : \((.*)(?:,| ;) \(\)\)', program)}


def encode_frame(shape, keys, diffs, vals=None, *, times=None):
    """Encode keys, values, signed diffs, then a little-endian u64 time for each row.
    With times=None the frame has zero lanes and needs a shared timestamp on its header."""
    rows = len(diffs)
    if len(keys) != rows or (vals is not None and len(vals) != rows) or (times is not None and len(times) != rows):
        raise ValueError('frame columns have different row counts')
    key_shape, val_shape = shape
    k = _encode_column(key_shape, keys)
    v = _encode_column(val_shape, vals if vals is not None else [()] * rows)
    out = bytearray(struct.pack('<4Q', rows, int(times is not None), len(k), len(v))) + k + v
    out += struct.pack(f'<{rows}q', *diffs)
    if times is not None:
        out += struct.pack(f'<{rows}Q', *times)
    return bytes(out)


class _Words:
    """A cursor over a frame's little-endian 64-bit words."""
    def __init__(self, data):
        self.data, self.at = data, 0

    def words(self, n, kind='Q'):
        fmt = f'<{n}{kind}'
        values = struct.unpack_from(fmt, self.data, self.at)
        self.at += (struct.calcsize(fmt) + 7) & ~7
        return values

    def word(self):
        return self.words(1)[0]

    def column(self, size, rows):
        """Read one server image, deriving child counts before reading leaves."""
        end = self.at + size
        if self.words(2) != (int.from_bytes(MAGIC, 'little'), rows):
            raise ValueError('invalid image header')
        nodes, count = [], 1
        while len(nodes) < count:
            kind, arg = self.words(2)
            extra = None
            if kind == 0 and arg in (5, 6, 7, 8, 9):
                extra, = self.words(1, 'q')  # Integer base.
            elif kind == 2 and arg == 2:
                extra = self.word()
            elif kind == 3 and self.word():
                extra = self.word()
            children = (0, arg, 1, arg)[kind]
            nodes.append((kind, arg, extra, range(count, count + children)))
            count += children
        counts, controls = [rows], {}
        for i, (kind, arg, extra, children) in enumerate(nodes):
            n = counts[i]
            if kind == 1:
                counts.extend([n] * arg)
            elif kind == 2:
                if arg in (0, 1):  # Legacy lengths.
                    lengths = self.words(n, INT_FORMATS[arg])
                elif arg == 2:
                    lengths = [extra] * n
                elif arg in (5, 6, 7, 8):
                    lengths = []
                    start = 0
                    for end_offset in self.words(n, INT_FORMATS[arg]):
                        if end_offset < start:
                            raise ValueError('decreasing list ends')
                        lengths.append(end_offset - start)
                        start = end_offset
                else:
                    raise ValueError(f'unknown list encoding {arg}')
                controls[i] = lengths
                counts.append(sum(lengths))
            elif kind == 3:
                tags = self.words(n, 'B') if extra is None else [extra] * n
                controls[i] = tags
                sizes = [0] * arg
                for t in tags:
                    sizes[t] += 1
                counts.extend(sizes)
        columns = {}
        for i, (kind, arg, extra, _) in enumerate(nodes):
            if kind == 0:
                n = counts[i]
                if arg == 2:
                    columns[i] = self.words(n, 'd')
                elif arg == 9:
                    columns[i] = [extra] * n
                elif arg in INT_FORMATS:
                    offsets = self.words(n, INT_FORMATS[arg])
                    base = extra if extra is not None else 0
                    if offsets and base + max(offsets) >= 1 << 63:
                        raise ValueError('integer outside i64 range')
                    columns[i] = [base + x for x in offsets] if base else offsets
                else:
                    raise ValueError(f'unknown leaf encoding {arg}')
        if self.at != end:
            raise ValueError('invalid image length')
        for i in reversed(range(count)):
            kind, arg, _, children = nodes[i]
            fields = [columns.pop(j) for j in children]
            if kind == 1:
                columns[i] = list(map(list, zip(*fields))) if arg else [[] for _ in range(counts[i])]
            elif kind == 2:
                values = iter(fields[0])
                columns[i] = [[next(values) for _ in range(n)] for n in controls[i]]
            elif kind == 3:
                lanes = list(map(iter, fields))
                columns[i] = [dict(tag=t, payload=next(lanes[t])) for t in controls[i]]
        return columns[0]


def decode(frames):
    """The rows of a binary peek's `data` frames: `[key, val, diff]`, by key. A frame is
    `rows | lanes | key_bytes | val_bytes | keys | vals | diffs | times` (see `interactive::runtime::frame`)."""
    result = []
    for kind, payload in frames:
        if kind != 'data':
            continue
        words = _Words(payload)
        rows, lanes = words.word(), words.word()
        if lanes:
            raise ValueError('a peek frame has no times')
        ks, vs = words.words(2)
        keys, vals = words.column(ks, rows), words.column(vs, rows)
        diffs = words.words(rows, 'q')
        if words.at != len(payload):
            raise ValueError("trailing frame data")
        result.extend(map(list, zip(keys, vals, diffs)))
    return sorted(result, key=lambda r: r[0])


def diagnostic_exports(lines):
    """Trace names published by the server before any benchmark programs are installed."""
    return [match[1] for line in lines
            if (match := re.match(r'trace name="([^"]+)"', line))]


class Server:
    def __init__(self, binary, log, workers, timeout, max_rss_gib):
        self.timeout, self.counter = timeout, 0
        self.epoch = 0
        self.interfaces = {}
        self.stream = self.reader = None
        self.log = log.open('wb')
        self.peak_rss = 0
        self.failure = None
        with socket.socket() as reservation:
            reservation.bind(('127.0.0.1', 0))
            port = reservation.getsockname()[1]
        env = dict(os.environ, DDIR_BIND=f'127.0.0.1:{port}', DDIR_WS_BIND='127.0.0.1:0',
                   DDIR_DIAGNOSTICS=os.environ.get('DDIR_DIAGNOSTICS', '0'), DDIR_WORKERS=str(workers))
        self.process = subprocess.Popen([str(binary)], stdin=subprocess.PIPE,
                                        stdout=subprocess.DEVNULL, stderr=self.log, env=env)
        self.stop_monitor = threading.Event()

        def monitor():
            while not self.stop_monitor.wait(1):
                try:
                    ps = subprocess.run(['ps', '-o', 'rss=', '-p', str(self.process.pid)],
                                        capture_output=True, text=True, timeout=2, check=False)
                    rss = int(ps.stdout.strip() or 0) * 1024
                    self.peak_rss = max(self.peak_rss, rss)
                    if rss > max_rss_gib * 1024**3:
                        self.failure = f'server RSS exceeded {max_rss_gib} GiB'
                        self.process.kill()
                        return
                except (OSError, ValueError, subprocess.TimeoutExpired) as error:
                    self.failure = f'RSS monitor failed: {error}'
                    if self.process.poll() is None:
                        self.process.kill()
                    return
        self.monitor = threading.Thread(target=monitor, daemon=True)
        self.monitor.start()
        try:
            deadline = time.monotonic() + timeout
            while True:
                try:
                    self.stream = socket.create_connection(('127.0.0.1', port), timeout=1)
                    break
                except OSError:
                    if self.process.poll() is not None or time.monotonic() > deadline:
                        raise RuntimeError(f'server did not start; see {log}') from None
                    time.sleep(0.02)
            self.stream.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            self.reader = self.stream.makefile('rb')
            self.diagnostics = ()
            if env['DDIR_DIAGNOSTICS'] == '1':
                _, (lines,) = self.commands(['list'])
                self.diagnostics = diagnostic_exports(lines)
        except BaseException:
            self.close()
            raise

    def commands(self, commands):
        """Time spin on its own round trip after all preceding seals are acknowledged."""
        if 'spin' not in commands:
            return self._exchange(commands)
        wait = commands.index('spin')
        before, after = commands[:wait], commands[wait + 1:]
        groups = []
        if before:
            groups.append(self._exchange(before))
        spin, response = self._exchange(['spin'])
        groups.append((spin, response))
        if after:
            groups.append(self._exchange(after))
        totals = {key: sum(metrics[key] for metrics, _ in groups) for key in spin}
        totals['spin_ms'] = spin['wire_ms']
        return totals, [reply for _, replies in groups for reply in replies]

    def _exchange(self, commands):
        start = time.perf_counter()
        ids, payload = [], []
        for command in commands:
            self.counter += 1
            rid = f'r{self.counter}'
            ids.append(rid)
            if isinstance(command, tuple):
                # A framed feed: its header line, then exactly its bytes.
                header, frame = command
                payload.append(f'{rid} {header}\n'.encode() + frame)
            else:
                payload.append((rid + ' ' + command.replace('{rid}', rid) + '\n').encode())
        wire = b''.join(payload)
        replies = {rid: [] for rid in ids}
        pending = set(ids)
        encoded = time.perf_counter()
        deadline = encoded + self.timeout
        self.stream.settimeout(self.timeout)
        self.stream.sendall(wire)
        received = 0
        while pending:
            remaining = deadline - time.perf_counter()
            if remaining <= 0:
                raise TimeoutError('command deadline exceeded')
            self.stream.settimeout(remaining)
            raw = self.reader.readline()
            received += len(raw)
            if not raw:
                raise RuntimeError(self.failure or 'server disconnected; see server log')
            rid, kind, *body = raw.decode().rstrip('\r\n').split(' ', 2)
            if rid not in pending:
                raise RuntimeError(f'unexpected response: {raw[:200]!r}')
            body = body[0] if body else ''
            if kind == 'frame':
                # `<rid> frame <kind> <nbytes>`, then exactly that many bytes.
                frame, length = body.split(' ')
                payload = self.reader.read(int(length))
                received += len(payload)
                replies[rid].append((frame, payload))
            elif kind == 'data':
                replies[rid].append(body)
            elif kind == 'ok':
                pending.remove(rid)
            else:
                raise RuntimeError(body)
        end = time.perf_counter()
        return dict(encode_ms=1000*(encoded-start), wire_ms=1000*(end-encoded),
                    bytes_sent=len(wire), bytes_received=received), [replies[rid] for rid in ids]

    def load(self, name, program, providers=('graph',)):
        """Collect the installed plan’s fed inputs and named outputs for seals and trims, and bind
        each named input to the output of that name, `.` written `_`, of one of `providers`."""
        source = re.sub(r'--[^\n]*', '', program)
        # A function's inputs are given by its callers, so read only what is outside all braces.
        nested = 1
        while nested: source, nested = re.subn(r'\{[^{}]*\}', '', source)
        inputs = sorted({int(number) for number in re.findall(r'\binput\s+(\d+)', source)})
        bindings = []
        for label in sorted(set(re.findall(r'\binput\s+([A-Za-z_]\w*)(?:\s+as\s+\w+)?\s*:', source))):
            found = [f'{p}::{o}' for p in providers if p in self.interfaces
                     for o in self.interfaces[p][1] if o.replace('.', '_') == label]
            if len(found) != 1:
                raise ValueError(f'{name}: input {label} matches {found or "no output"} of {providers}')
            bindings.append(f' {label}={found[0]}')
        outputs = re.findall(r'\boutput\s+"([^"]+)"', source)
        self.interfaces[name] = inputs, outputs
        return f'load {name}{"".join(bindings)} begin\n{program}\n{{rid}} end-load'

    def drop(self, name):
        del self.interfaces[name]
        return f'drop {name}'

    @property
    def input_ports(self):
        return [(program, index) for program, (inputs, _) in self.interfaces.items() for index in inputs]

    @property
    def output_traces(self):
        return [f'{program}::{output}' for program, (_, outputs) in self.interfaces.items() for output in outputs]

    @staticmethod
    def feed(program, index, rows, diff, shape=None, *, epoch):
        """Rows with unit values for `program`'s input `index`, each at `diff`: as text, or as one
        binary frame when `shape` (the input's declared shapes, parsed) is given."""
        if shape is not None:
            frame = encode_frame(shape, list(rows), [diff] * len(rows), times=[epoch] * len(rows))
            return f'feed {program} {index} frame {len(frame)}', frame
        body = '\n'.join(term(row) + f' diff={diff}' for row in rows)
        return f'feed {program} {index} time={epoch} begin\n{body}\n{{rid}} end-feed'

    def close(self):
        self.stop_monitor.set()
        self.monitor.join(timeout=3)
        if self.reader:
            self.reader.close()
        if self.stream:
            self.stream.close()
        if self.process.poll() is None:
            try:
                self.process.stdin.write(b'exit\n')
                self.process.stdin.flush()
                self.process.wait(timeout=5)
            except (BrokenPipeError, subprocess.TimeoutExpired):
                self.process.kill()
                self.process.wait()
        self.process.stdin.close()
        self.log.close()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()
