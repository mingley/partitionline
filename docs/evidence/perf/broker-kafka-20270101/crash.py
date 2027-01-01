#!/usr/bin/env python3
"""SIGKILL the broker while clients write, restart it, and compare stored with acknowledged.

crash.py OPERATOR BENCH_PRODUCE ROUNDS [serve options...]
Each round uses a new directory. Every acknowledged record must still be there, and
the stored end offset must not exceed what the clients sent.
"""
import os, random, re, shutil, signal, socket, struct, subprocess, sys, tempfile, time
op, client, rounds, opts = sys.argv[1], sys.argv[2], int(sys.argv[3]), sys.argv[4:]; PORT = 29392; PARTS = 6
env = {k: os.environ[k] for k in ('PATH', 'HOME') if k in os.environ}
def rpc(key, ver, body):
    s = socket.create_connection(('127.0.0.1', PORT), 10); r = struct.pack('>hhih', key, ver, 7, 1) + b'b' + body
    s.sendall(struct.pack('>i', len(r)) + r); f = s.makefile('rb'); n, = struct.unpack('>i', f.read(4)); d = f.read(n); s.close(); return d
def start(d):
    p = subprocess.Popen([op, 'serve', '--data', d, '--listen', f'127.0.0.1:{PORT}', '--advertise-host', '127.0.0.1', '--cluster', 'c', *opts], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    line = p.stdout.readline(); assert line.startswith('ready'), line + p.stdout.read(); return p
def ends():
    b = struct.pack('>iih', -1, 1, 1) + b't' + struct.pack('>i', PARTS) + b''.join(struct.pack('>iq', i, -1) for i in range(PARTS))
    d = rpc(2, 1, b)[4+4+2+1+4:]; out = []
    for i in range(PARTS):
        _, err, _, off = struct.unpack('>ihqq', d[i*22:i*22+22]); assert err == 0, err; out.append(off)
    return sum(out)
for r in range(rounds):
    d = tempfile.mkdtemp(prefix='crash-', dir='/tmp/bench'); p = start(d)
    rpc(19, 2, struct.pack('>ih', 1, 1) + b't' + struct.pack('>ihiiib', PARTS, 1, 0, 0, 20000, 0))
    e = dict(env, KAFKA_BOOTSTRAP=f'127.0.0.1:{PORT}', KAFKA_TOPIC='t', COUNT='50000000', WARMUP='0', PARTITIONS=str(PARTS), LINGER_MS='0', BATCH_RECORDS='20', CONNECTIONS='2', DELIVERY_TIMEOUT_MS='1500', RUN_TIMEOUT_MS='3500')
    cs = [subprocess.Popen([client], env=e, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) for _ in range(3)]
    time.sleep(random.uniform(.5, 1.5)); p.send_signal(signal.SIGKILL); p.wait()
    outs = [c.communicate(timeout=60) for c in cs]
    acked = sum(int(re.search(r'"acknowledged_total"\s*:\s*(\d+)', o + x)[1]) for o, x in outs)
    sent = sum(int(re.search(r'"accepted_total"\s*:\s*(\d+)', o + x)[1]) for o, x in outs)
    p = start(d); stored = ends(); p.send_signal(signal.SIGTERM); assert p.wait(20) == 0, p.stdout.read()
    print(f'round {r}: acked {acked} stored {stored} sent {sent}', flush=True); assert acked and acked <= stored <= sent
    shutil.rmtree(d)
print('ok')
