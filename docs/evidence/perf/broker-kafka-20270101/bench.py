#!/usr/bin/env python3
"""Compare partitionline-broker with Apache Kafka, one fresh, warmed broker at a time.

kafka-sync   flush.messages=1: fsync before every acknowledgment, like our default.
kafka        stock settings: acknowledges from the page cache.
NAME=PATH    an operator binary (always fsyncs); NAME=PATH,--opt,value adds serve options.
"""
import argparse, json, os, random, re, shutil, signal, socket, statistics as st, struct, subprocess, sys, tempfile, threading, time
from pathlib import Path

P = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
P.add_argument('brokers', nargs='+'); P.add_argument('--kafka', default='/tmp/bench/kafka_2.13-4.4.0')
P.add_argument('--client', default='/tmp/bench/client/release/examples')
P.add_argument('--rounds', type=int, default=1); P.add_argument('--cells', default='')
P.add_argument('--seed', type=int, default=1); P.add_argument('--out'); P.add_argument('--scale', type=float, default=1)
P.add_argument('--keep-data', action='store_true')
A = P.parse_args(); PORT = 29092
BASE = {k: v for k, v in os.environ.items() if k in ('PATH', 'HOME', 'LANG', 'JAVA_HOME')}
PARTS = 6

def rpc(key, ver, body):
    s = socket.create_connection(('127.0.0.1', PORT), 10)
    req = struct.pack('>hhih', key, ver, 7, 1) + b'b' + body
    s.sendall(struct.pack('>i', len(req)) + req); f = s.makefile('rb')
    n, = struct.unpack('>i', f.read(4)); r = f.read(n); s.close(); return r
def create(topic, sync):
    t = topic.encode(); cfg = b''
    if sync: cfg = struct.pack('>h', 14) + b'flush.messages' + struct.pack('>h', 1) + b'1'
    b = struct.pack('>i', 1) + struct.pack('>h', len(t)) + t + struct.pack('>ihi', PARTS, 1, 0) + struct.pack('>i', 1 if sync else 0) + cfg
    r = rpc(19, 2, b + struct.pack('>ib', 20000, 0))
    err, = struct.unpack('>h', r[4+4+4+2+len(t):][:2])
    if err: raise SystemExit(f'create {topic}: error {err}')

class Broker:
    def __init__(s, spec):
        s.sync = spec == 'kafka-sync'; s.dir = Path(tempfile.mkdtemp(prefix='bb-', dir='/tmp/bench')); s.log = open(s.dir / 'log', 'w')
        if spec.startswith('kafka'):
            c = s.dir / 'p'; c.write_text(f'''process.roles=broker,controller
node.id=1
controller.quorum.voters=1@127.0.0.1:29093
listeners=PLAINTEXT://127.0.0.1:{PORT},CONTROLLER://127.0.0.1:29093
advertised.listeners=PLAINTEXT://127.0.0.1:{PORT}
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
log.dirs={s.dir}/d
offsets.topic.replication.factor=1
''')
            env = dict(BASE, KAFKA_HEAP_OPTS='-Xms2g -Xmx2g', LOG_DIR=str(s.dir / 'l')); h = A.kafka + '/bin/'
            subprocess.run([h + 'kafka-storage.sh', 'format', '-t', 'MkU3OEVBNTcwNTJENDM2Qk', '-c', c], env=env, check=True, capture_output=True)
            cmd = [h + 'kafka-server-start.sh', c]
        else:
            env = BASE; path, *opts = spec.split('=', 1)[1].split(',')
            cmd = [path, 'serve', '--data', s.dir / 'd', '--listen', f'127.0.0.1:{PORT}', '--advertise-host', '127.0.0.1', '--cluster', 'bench', '--max-stores', '128', *opts]
        s.p = subprocess.Popen([str(x) for x in cmd], env=env, stdout=s.log, stderr=subprocess.STDOUT, start_new_session=True)
        for _ in range(300):
            try: rpc(18, 0, b''); break
            except OSError: time.sleep(.1)
            if s.p.poll() is not None: raise SystemExit((s.dir / 'log').read_text())
        else: raise SystemExit('broker did not start')
    def cpu(s):
        f = Path(f'/proc/{s.p.pid}/stat').read_text().rsplit(')', 1)[1].split(); return (int(f[11]) + int(f[12])) / os.sysconf('SC_CLK_TCK')
    def stop(s):
        s.p.send_signal(signal.SIGTERM); s.p.wait(60); s.log.close()
        if not A.keep_data: shutil.rmtree(s.dir, ignore_errors=True)

def client(name, n=1, **env):
    e = dict(BASE, KAFKA_BOOTSTRAP=f'127.0.0.1:{PORT}', **{k: str(v) for k, v in env.items()})
    ps = [subprocess.Popen([f'{A.client}/{name}'], env=e, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) for _ in range(n)]
    out = []
    for p in ps:
        o, err = p.communicate(timeout=300)
        if p.returncode: raise SystemExit(f'{name} {env}: {err[-800:]}')
        out.append(json.loads([l for l in o.splitlines() if l.startswith('{')][-1]))
    return out

def produce(topic, count, **kw):
    env = dict(KAFKA_TOPIC=topic, COUNT=count, WARMUP=0, PARTITIONS=PARTS, PAYLOAD_BYTES=100, CONNECTIONS=1, MAX_IN_FLIGHT=5)
    n = kw.pop('n', 1); env.update(kw); r = client('bench_produce', n, **env); assert all(x['acked'] == count for x in r)
    return dict(rate=sum(x['acked_rec_s'] for x in r))
def fetch(topic, count, n=1, **kw):
    r = client('bench_fetch', n, KAFKA_TOPIC=topic, COUNT=count, **kw)
    k = next(k for k in r[0] if k.endswith('rec_s')); return dict(rate=sum(x[k] for x in r))
def latency(topic, count, n=1, **kw):
    r = client('bench_latency', n, KAFKA_TOPIC=topic, COUNT=count, WARMUP=200, MODE='produce', **kw)
    return dict(rate=sum(1e6 / x['mean_us'] for x in r), p50=st.median(x['p50_us'] for x in r), p99=st.median(x['p99_us'] for x in r))

def mixed(topic, lat, count, n_lat):
    """Four readers of a stored topic while 8 clients send and wait. Rate is the readers'."""
    create(lat, SYNC); time.sleep(.5); box = {}
    th = threading.Thread(target=lambda: box.update(latency(lat, n_lat, n=8))); th.start(); time.sleep(.15)
    r = fetch(topic, count, n=4); th.join(); return dict(rate=r['rate'], p50=box['p50'], p99=box['p99'])

# (cell, topic, function). Fetch cells read the topic an earlier cell filled.
def cells(s):
    B, S, L = int(3_000_000 * s), int(240_000 * s), int(6000 * s)
    return [
        ('produce bulk 100B', 'bulk', lambda t: produce(t, B)),
        ('fetch bulk 100B', 'bulk', lambda t: fetch(t, B)),
        ('fetch bulk x4 clients', 'bulk', lambda t: fetch(t, B, n=4)),
        ('fetch bulk x4 + 8 writers', 'bulk', lambda t: mixed(t, t + '-mix', B, L // 2)),
        ('produce bulk 1KB', 'kb', lambda t: produce(t, B // 6, PAYLOAD_BYTES=1000)),
        ('produce 4 clients 16KB batches', 'mid', lambda t: produce(t, B // 6, n=4, BATCH_BYTES=16384)),
        ('produce 10-record batches', 'small', lambda t: produce(t, S, BATCH_RECORDS=10, LINGER_MS=0)),
        ('fetch 10-record batches', 'small', lambda t: fetch(t, S)),
        ('send-and-wait 1 client', 'lat', lambda t: latency(t, L)),
        ('send-and-wait 16 clients', 'lat16', lambda t: latency(t, L // 4, n=16)),
    ]

signal.signal(signal.SIGTERM, lambda *_: sys.exit('stopped'))  # lets a timeout stop the broker too
rows = []; rng = random.Random(A.seed); want = A.cells.split(',') if A.cells else None
for rnd in range(A.rounds):
    order = A.brokers[:]; rng.shuffle(order)
    for spec in order:
        name = spec.split('=')[0]; b = Broker(spec); SYNC = b.sync
        try:
            for phase, scale in (('warm', .3), ('run', A.scale)):
                made = set(); chosen = cells(scale)
                if want:
                    hit = {t for c, t, _ in chosen if any(w in c for w in want)}
                    chosen = [x for x in chosen if any(w in x[0] for w in want) or (x[1] in hit and x[0].startswith('produce'))]
                for cell, t, f in chosen:
                    topic = f'{phase}-{t}'
                    if topic not in made: create(topic, b.sync); made.add(topic); time.sleep(.5)
                    c0, t0 = b.cpu(), time.time(); r = f(topic); r.update(cpu=round(b.cpu() - c0, 2), wall=round(time.time() - t0, 2))
                    if phase == 'run': rows.append(dict(round=rnd, broker=name, cell=cell, **r))
                    print(phase, name, cell, r, file=sys.stderr, flush=True)
        finally: b.stop()
if A.out: Path(A.out).write_text(json.dumps(rows, indent=1) + '\n')
names = [x.split('=')[0] for x in A.brokers]
print(f"{'cell':32}" + ''.join(f'{n:>34}' for n in names) + '   (rate/s, broker CPU s, p50/p99 us)')
for cell in dict.fromkeys(r['cell'] for r in rows):
    line = f'{cell:32}'
    for n in names:
        v = [r for r in rows if r['cell'] == cell and r['broker'] == n]; m = lambda k: st.median(r[k] for r in v)
        s = f"{m('rate'):,.0f}  {m('cpu'):.2f}s" + (f"  {m('p50'):.0f}/{m('p99'):.0f}" if 'p50' in v[0] else '')
        line += f'{s:>34}'
    print(line)
