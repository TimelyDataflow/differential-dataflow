"""Feeds as binary frames against a real server: what a frame stages is what a peek answers with,
and the same as the rows fed as text."""
import argparse
from pathlib import Path
import struct
import sys
import tempfile

from client import Server, decode, encode_frame, parse_shape

SHAPE = '(int, List(int), float, List(List(int)))'
ROWS = [
    (0, '', 0.0, []),
    (1, 'hé', 2.5, [[1, 2], []]),
    (-7, [300, 1], -1.25, [[255]]),
    (2**40, 'text', 1e300, [[-1], [2**62]]),
]


def text_row(row):
    """A row as `feed … begin` reads it: a tuple, its lists and floats spelled out."""
    def term(value):
        if isinstance(value, float):
            return repr(value)
        if isinstance(value, str):
            value = list(value.encode())
        if isinstance(value, list):
            return 'list(' + ','.join(map(term, value)) + ')'
        return str(value)
    return 'tuple(' + ','.join(map(term, row)) + ')'


def check_integer_frames():
    # The server can narrow columns further than the feed encoder does.
    for code, base, payload, want in [
        (5, -128, bytes([0, 128, 255]) + bytes(5), [-128, 0, 127]),
        (6, -1, struct.pack('<3H2x', 0, 1, 65535), [-1, 0, 65534]),
        (7, -1, struct.pack('<3I4x', 0, 1, (1 << 32) - 1), [-1, 0, (1 << 32) - 2]),
        (8, -(1 << 63), struct.pack('<3Q', 0, 1 << 63, (1 << 64) - 1), [-(1 << 63), 0, (1 << 63) - 1]),
        (9, -7, b'', [-7] * 3),
    ]:
        keys = struct.pack('<8sQQQq', b'CORGIAR2', 3, 0, code, base) + payload
        vals = struct.pack('<8sQQQ', b'CORGIAR2', 3, 1, 0)
        frame = struct.pack('<4Q', 3, 0, len(keys), len(vals)) + keys + vals + struct.pack('<3q', 1, 1, 1)
        assert decode([('data', frame)]) == [[k, [], 1] for k in want]
        encoded = encode_frame(('int', 'unit'), want, [1] * 3)
        assert decode([('data', encoded)]) == [[k, [], 1] for k in want]


def check_list_frames():
    # List controls precede the child payload and end on a word boundary.
    def read(code, control, payload):
        keys = struct.pack('<8s3Q', b'CORGIAR2', 3, 2, code)
        if code == 2:
            keys += control
        keys += bytes(16)  # Child is a byte column.
        if code != 2:
            keys += control
        keys += payload
        vals = struct.pack('<8s3Q', b'CORGIAR2', 3, 1, 0)
        frame = struct.pack('<4Q', 3, 0, len(keys), len(vals)) + keys + vals + struct.pack('<3q', 1, 1, 1)
        return [key for key, _, _ in decode([('data', frame)])]

    for code, fmt in [(0, 'B'), (1, 'Q'), (5, 'B'), (6, 'H'), (7, 'I'), (8, 'Q')]:
        values = [1, 0, 2] if code < 2 else [1, 1, 3]
        control = struct.pack('<3' + fmt, *values)
        control += bytes(-len(control) % 8)
        assert read(code, control, bytes([7, 8, 9]) + bytes(5)) == [[], [7], [8, 9]]
    assert read(2, bytes(8), b'') == [[], [], []]
    try:
        read(5, bytes([1, 0, 3]) + bytes(5), bytes(8))
    except ValueError as error:
        assert 'decreasing' in str(error)
    else:
        raise AssertionError('accepted decreasing list ends')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--server', type=Path, required=True)
    parser.add_argument('--workers', type=int, default=1)
    args = parser.parse_args()
    check_integer_frames()
    check_list_frames()
    shape = (parse_shape(SHAPE), 'unit')
    diffs = [1, 3, -2, 1]
    with tempfile.TemporaryDirectory() as folder:
        with Server(args.server, Path(folder) / 'server.log', args.workers, 60, 4) as server:
            program = '\n'.join(f'input {slot} as {name}_in : ({SHAPE}, ());\noutput {name} = {name}_in;'
                                for slot, name in enumerate(('framed', 'texted', 'shared')))
            times = [1, 0, 1, 0]  # Deliberately out of arrival order.
            frame = encode_frame(shape, ROWS, diffs, times=times)
            shared = encode_frame(shape, ROWS, diffs, times=None)
            body = '\n'.join(f'{text_row(row)} diff={diff} time={t}'
                             for row, diff, t in zip(ROWS, diffs, times))
            server.commands([server.load('feeds', program),
                (f'feed feeds 0 frame {len(frame)}', frame),
                f'feed feeds 1 begin\n{body}\n{{rid}} end-feed',
                (f'feed feeds 2 time=0 frame {len(shared)}', shared),
                *(f'seal {program} {slot} {server.epoch + 1}' for program, slot in server.input_ports),
                *(['diag'] if server.diagnostics else []),
                'spin',
                *(f'trim {trace} {server.epoch}' for trace in (*server.output_traces, *server.diagnostics))])
            server.epoch += 1
            def key(row):
                text = list(row[1].encode()) if isinstance(row[1], str) else row[1]
                return [row[0], text, row[2], row[3]]
            want = sorted(([key(row), [], diff] for row, diff in zip(ROWS, diffs)), key=lambda r: r[0])
            early = sorted(([key(row), [], diff] for row, diff, t in zip(ROWS, diffs, times) if t == 0),
                           key=lambda r: r[0])
            _, (framed, texted, shared_rows) = server.commands([
                f'peek feeds::{name} as-of 0 as corgi' for name in ('framed', 'texted', 'shared')])
            assert decode(framed) == decode(texted) == early
            assert decode(shared_rows) == want
            # A shared header cannot override the timestamps already in a frame.
            try:
                server.commands([(f'feed feeds 0 time=1 frame {len(frame)}', frame)])
                raise AssertionError('a shared header overrode per-row times')
            except RuntimeError as error:
                assert 'header' in str(error), error
            # A zero-lane frame's shared timestamp must still be writable.
            try:
                server.commands([(f'feed feeds 2 time=0 frame {len(shared)}', shared)])
                raise AssertionError('a zero-lane frame wrote behind the sealed frontier')
            except RuntimeError as error:
                assert 'frontier' in str(error), error
            # A frame of other shapes is refused, and the session reads on.
            other = encode_frame((parse_shape('(int)'), 'unit'), [(1,)], [1])
            try:
                server.commands([(f'feed feeds 0 time={server.epoch} frame {len(other)}', other)])
                raise AssertionError('a frame of other shapes was accepted')
            except RuntimeError as error:
                assert 'shape' in str(error), error
            server.commands([
                *(f'seal {program} {slot} {server.epoch + 1}' for program, slot in server.input_ports),
                *(['diag'] if server.diagnostics else []),
                'spin',
                *(f'trim {trace} {server.epoch}' for trace in (*server.output_traces, *server.diagnostics))])
            server.epoch += 1
            _, (framed, texted) = server.commands([f'peek feeds::{name} as-of 1 as corgi'
                                                  for name in ('framed', 'texted')])
            assert decode(framed) == decode(texted) == want
    print(f'OK ({args.workers} workers)')


if __name__ == '__main__':
    sys.exit(main())
