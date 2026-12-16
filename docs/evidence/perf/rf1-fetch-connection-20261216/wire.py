"""Serve identical retained Java histories. Time plaintext Kafka Fetch v6 round trips."""
import argparse
import contextlib
import gzip
import hashlib
import itertools
import json
import os
import random
import shutil
import socket
import statistics
import struct
import subprocess
import tempfile
import time
from pathlib import Path

ORDER = list(itertools.permutations(('before', 'candidate', 'copy')))
DATA = Path('broker-refresh/candidate-data')


def string(s):
    b = s.encode()
    return struct.pack('>h', len(b)) + b


def varint(d, at):
    raw = 0
    for shift in range(0, 70, 7):
        c = d[at]
        at += 1
        raw |= (c & 127) << shift
        if c < 128:
            return (raw >> 1 ^ -(raw & 1), at)
    raise ValueError('overlong varint')


def verify(payload, offset, n):
    assert payload[16] == 2 and struct.unpack_from('>q', payload)[0] == offset
    assert struct.unpack_from('>i', payload, 8)[0] + 12 == len(payload)
    assert struct.unpack_from('>i', payload, 23)[0] + 1 == n == struct.unpack_from('>i', payload, 57)[0]
    at = 61
    for j in range(n):
        size, at = varint(payload, at)
        end = at + size
        assert payload[at] == 0
        _, at = varint(payload, at + 1)
        delta, at = varint(payload, at)
        assert delta == j
        kl, at = varint(payload, at)
        assert kl == -1
        vl, at = varint(payload, at)
        assert vl > 0 and payload[at:at + vl] == str(offset + j).encode()
        headers, at = varint(payload, at + vl)
        assert headers == 0 and at == end
    assert at == len(payload)


def histories():
    expected = {d: n for n, d in json.loads(Path('queue-0/identity.json').read_text())['hashes'].items()}
    data = {}
    for f in DATA.joinpath('partitions').glob('*.journal'):
        d = f.read_bytes()
        at = 24
        stream = bytearray()
        offset = 0
        starts = []
        assert d[:8] == b'PLJRNL01'
        while at < len(d):
            magic, ln, base, count = struct.unpack_from('>8sIQI', d, at)
            assert magic == b'PLENTRY1' and base == offset and (count > 0)
            p = d[at + 32:at + 32 + ln]
            at += ln + 32
            verify(p, offset, count)
            starts.append((offset, len(stream)))
            stream.extend(p)
            offset += count
        assert offset == 4500 and at == len(d)
        digest = hashlib.sha256(stream).hexdigest()
        data[expected.pop(digest)] = (bytes(stream), starts)
    assert not expected and len(data) == 6
    return sorted(data.items())


@contextlib.contextmanager
def serve(root, name, binary, cpu):
    with tempfile.TemporaryDirectory(dir=root) as work, open(root / f'{name}.log', 'ab') as log:
        private = Path(work) / 'run'
        shutil.copytree(DATA, private)
        with socket.socket() as tmp:
            tmp.bind(('127.0.0.1', 0))
            addr = tmp.getsockname()
        proc = subprocess.Popen(
            ['taskset', '-c', str(cpu), str(binary.resolve()), 'serve',
             '--data', str(private), '--listen', '127.0.0.1:' + str(addr[1]),
             '--advertise-host', '127.0.0.1', '--cluster', 'scan-study'],
            stdout=log, stderr=log,
            env={**os.environ, 'TOKIO_WORKER_THREADS': '1'},
        )
        try:
            for _ in range(500):
                if proc.poll() is not None:
                    raise RuntimeError(str(root / f'{name}.log'))
                try:
                    s = socket.create_connection(addr, timeout=5)
                    break
                except ConnectionRefusedError:
                    time.sleep(0.01)
            else:
                raise TimeoutError(addr)
            with s:
                s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                yield s
        finally:
            if proc.poll() is None:
                proc.terminate()
            proc.wait(10)


def receive(s, buf):
    while buf:
        n = s.recv_into(buf)
        if not n:
            raise EOFError()
        buf = buf[n:]


def fetch(s, topic, pair, page, seq, buf):
    payload, starts = pair
    off = 0
    at = 0
    idx = 0
    times = []
    while at < len(payload):
        header = struct.pack('>hhi', 1, 6, seq + len(times)) + string('scan')
        body = (
            struct.pack('>iiiiBi', -1, 0, 1, page, 0, 1) + string(topic)
            + struct.pack('>iiqqi', 1, 0, off, -1, page)
        )
        frame = struct.pack('>i', len(header) + len(body)) + header + body
        expected = (
            struct.pack('>iii', seq + len(times), 0, 1) + string(topic)
            + struct.pack('>iihqqqi', 1, 0, 0, 4500, 4500, 0, -1)
        )
        begin = time.monotonic_ns()
        s.sendall(frame)
        receive(s, buf[:4])
        ln = struct.unpack_from('>i', buf)[0]
        assert 0 < ln <= len(buf)
        receive(s, buf[:ln])
        times.append(time.monotonic_ns() - begin)
        x = len(expected)
        assert buf[:x] == expected
        size = struct.unpack_from('>i', buf, x)[0]
        x += 4
        assert 0 < size <= page and x + size == ln and (buf[x:ln] == payload[at:at + size])
        at += size
        if at < len(payload):
            import bisect
            idx = bisect.bisect_left(starts, at, key=lambda s: s[1])
            off, pos = starts[idx]
            assert pos == at
    assert at == len(payload)
    return times


def tails(ns):
    q = statistics.quantiles(ns, n=100, method='inclusive')
    return [round(y / 1000000.0, 5) for y in [statistics.median(ns), q[94], q[98], max(ns)]]


def summary(rows):
    result = {}
    for page in sorted({r[5] for r in rows}):
        for stage in ['first', 'reuse']:
            values = {}
            blocks = {}
            for name in ORDER[0]:
                data = [
                    (b, sum(ns)) for b, rep, k, h, slot, pg, ns in rows
                    if pg == page and slot == name and (
                        stage == 'first' and rep == -1 and k == 0
                        or stage == 'reuse' and rep >= 0
                    )
                ]
                if not data:
                    continue
                values[name] = dict(scans=len(data), p50_p95_p99_max_ms=tails([t for _, t in data]))
                blocks[name] = [
                    statistics.median([t for block, t in data if block == b])
                    for b in sorted({b for b, _ in data})
                ]
            if not values:
                continue
            for name in ['candidate', 'copy']:
                ratios = [b / c for b, c in zip(blocks['before'], blocks[name])]
                rng = random.Random(1729)
                boot = sorted((statistics.median(rng.choices(ratios, k=len(ratios))) for _ in range(5000)))
                values[name].update(
                    paired_ratio_p50_95=[
                        round(t, 4) for t in (statistics.median(ratios), boot[124], boot[4874])
                    ],
                    blocks_faster=sum(t > 1 for t in ratios),
                )
            result[str(page) + ' ' + stage] = values
    return result


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('output', type=Path)
    p.add_argument('--before', type=Path, default=Path('before'))
    p.add_argument('--candidate', type=Path, default=Path('candidate'))
    p.add_argument('--blocks', type=int, default=12)
    p.add_argument('--rounds', type=int, default=10)
    p.add_argument('--broker', type=int, default=3)
    p.add_argument('--client', type=int, default=4)
    p.add_argument('--small-pages', action='store_true')
    args = p.parse_args()
    if not __debug__ or args.blocks <= 0 or args.blocks % 6 or args.rounds <= 0:
        p.error("Use normal Python with a positive multiple of six blocks and positive rounds")
    os.sched_setaffinity(0, {args.client})
    topics = histories()
    ops = dict(before=args.before, candidate=args.candidate, copy=args.candidate)
    ids = {k: hashlib.sha256(v.read_bytes()).hexdigest() for k, v in ops.items()}
    root = args.output
    root.mkdir()
    buf = memoryview(bytearray(1024 * 1024 + 512))
    rows = []
    cases = [(n, 1024 * 1024) for n in range(len(topics))]
    if args.small_pages:
        cases += [(n, 65536) for n in range(len(topics))]
    seq = 0
    for b in range(args.blocks):
        with contextlib.ExitStack() as stack:
            sockets = {
                name: stack.enter_context(serve(root, name, ops[name], args.broker))
                for name in ORDER[b % 6]
            }
            for rep in range(-1, args.rounds):
                for k in range(len(cases)):
                    n, pg = cases[(k + rep + 1 + b) % len(cases)]
                    topic, pair = topics[n]
                    for slot in ORDER[(b + 2 * rep + k) % 6]:
                        seq += 10
                        ns = fetch(sockets[slot], topic, pair, pg, seq, buf)
                        rows.append((b, rep, k, topic, slot, pg, ns))
    with gzip.open(root / 'rows.json.gz', 'wt') as out:
        json.dump(dict(settings=vars(args), binaries=ids, rows=rows), out, default=str)
    report = summary(rows)
    (root / 'summary.json').write_text(json.dumps(report, indent=2) + '\n')
    for tag, val in report.items():
        print(tag, val, flush=True)


if __name__ == '__main__':
    main()
