#!/usr/bin/env python3
"""Compare producers against one Apache Kafka broker.

Each run gets a new topic. The order of the clients is shuffled within every
round, and the broker's end offsets must equal the acknowledged records.
See README.md for how to build the peers.
"""
import argparse, json, os, random, re, resource, shutil, statistics, subprocess, sys, tempfile, time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[4]
CELLS = {
    'plaintext': {},
    'lz4': {'COMPRESSION': 'lz4'},
    'idempotent': {'IDEMPOTENT': '1', 'ACKS': '-1'},
    'tls': {'tls': True},
    'scram-sha-256': {'sasl': 'SCRAM-SHA-256'},
}
PARTITIONS = 6
USER, PASSWORD = 'bench', 'bench-secret'  # throwaway, for a loopback broker


def sh(args, **kw):
    r = subprocess.run([str(a) for a in args], capture_output=True, text=True, **kw)
    if r.returncode:
        raise SystemExit(f'{args[0]} failed: {r.stdout[-1500:]}{r.stderr[-1500:]}')
    return r.stdout


class Broker:
    def __init__(self, home, work):
        self.home, self.work = Path(home), Path(work)
        self.env = {k: v for k, v in os.environ.items() if k != 'JAVA_TOOL_OPTIONS'}
        self.env.update(KAFKA_HEAP_OPTS='-Xms2g -Xmx2g', LOG_DIR=str(self.work / 'log'))

    def start(self):
        w = self.work
        (w / 'leaf.ext').write_text('subjectAltName=DNS:localhost,IP:127.0.0.1\nbasicConstraints=CA:FALSE\n')
        sh(['openssl', 'req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-days', '2', '-keyout', w / 'ca.key',
            '-out', w / 'ca.pem', '-subj', '/CN=bench-ca'])
        sh(['openssl', 'req', '-newkey', 'rsa:2048', '-nodes', '-keyout', w / 'key.pem', '-out', w / 'leaf.csr', '-subj', '/CN=localhost'])
        sh(['openssl', 'x509', '-req', '-in', w / 'leaf.csr', '-CA', w / 'ca.pem', '-CAkey', w / 'ca.key', '-CAcreateserial',
            '-days', '2', '-extfile', w / 'leaf.ext', '-out', w / 'leaf.pem'])
        sh(['openssl', 'pkcs12', '-export', '-in', w / 'leaf.pem', '-inkey', w / 'key.pem', '-out', w / 'b.p12', '-passout', 'pass:benchpass'])
        (w / 'server.properties').write_text(f'''process.roles=broker,controller
node.id=1
controller.quorum.voters=1@localhost:29093
listeners=PLAINTEXT://localhost:29092,SSL://localhost:29094,SASL_PLAINTEXT://localhost:29095,CONTROLLER://localhost:29093
advertised.listeners=PLAINTEXT://localhost:29092,SSL://localhost:29094,SASL_PLAINTEXT://localhost:29095
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,SSL:SSL,SASL_PLAINTEXT:SASL_PLAINTEXT
ssl.keystore.type=PKCS12
ssl.keystore.location={w}/b.p12
ssl.keystore.password=benchpass
sasl.enabled.mechanisms=SCRAM-SHA-256
listener.name.sasl_plaintext.scram-sha-256.sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required;
log.dirs={w}/data
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
file.delete.delay.ms=1000
''')
        uuid = sh([self.home / 'bin/kafka-storage.sh', 'random-uuid'], env=self.env).split()[-1]
        sh([self.home / 'bin/kafka-storage.sh', 'format', '-t', uuid, '-c', w / 'server.properties',
            '--add-scram', f'SCRAM-SHA-256=[name={USER},password={PASSWORD}]'], env=self.env)
        self.p = subprocess.Popen([self.home / 'bin/kafka-server-start.sh', w / 'server.properties'], env=self.env,
                                  stdout=open(w / 'broker.log', 'w'), stderr=subprocess.STDOUT, start_new_session=True)
        for _ in range(60):
            time.sleep(1)
            if 'Kafka Server started' in (w / 'broker.log').read_text():
                return
        raise SystemExit('broker did not start')

    def tool(self, name, *args):
        return sh([self.home / 'bin' / name, '--bootstrap-server', 'localhost:29092', *args], env=self.env)

    def end_offsets(self, topic):
        out = self.tool('kafka-get-offsets.sh', '--topic', topic)
        return sum(int(m) for m in re.findall(rf'^{topic}:\d+:(\d+)$', out, re.M))

    def stop(self):
        self.p.terminate()
        self.p.wait(60)


def run(client, cell, topic, a, work):
    c = dict(CELLS[cell]); tls = c.pop('tls', False); sasl = c.pop('sasl', None)
    port = 29094 if tls else 29095 if sasl else 29092
    env = {k: v for k, v in os.environ.items() if k in ('PATH', 'HOME', 'JAVA_HOME', 'LANG')}
    env.update(KAFKA_BOOTSTRAP=f'localhost:{port}', KAFKA_TOPIC=topic, COUNT=str(a.count), WARMUP=str(a.warmup),
               WARMUP_SECS='0', PARTITIONS=str(PARTITIONS), PAYLOAD_BYTES='100', PAYLOAD_MODE='seeded', KEY_MODE='id',
               RECORD_SEED='0x5EED0001', ACKS='1', IDEMPOTENT='0', LINGER_MS='5', BATCH_BYTES='1000000',
               MAX_IN_FLIGHT='5', COMPRESSION='none')
    env.update(c)
    if tls: env['TLS_CA_PEM'] = str(work / 'ca.pem')
    if sasl: env.update(SASL_MECHANISM=sasl, SASL_USERNAME=USER, SASL_PASSWORD=PASSWORD)
    result = work / f'{topic}.json'
    if client.startswith('partitionline'):
        env.update(CONNECTIONS='1', BATCH_RECORDS='32768', QUEUE_KBYTES='32768', BUFFER_MEMORY='33554432')
        cmd = [a.partitionline]
    else:
        env.update(QUEUE_KBYTES='32768', QUEUE_MESSAGES='1000000', LATENCY_SAMPLES='0' if client == 'librdkafka' else '1',
                   BROKER_IMAGE='native:apache-kafka-4.4.0', BROKER_VERSION='4.4.0')
        if client == 'librdkafka':
            env['BATCH_RECORDS'] = '32768'
            cmd = [sys.executable, ROOT / 'benchmarks/peers/librdkafka/run.py', 'produce', '--binary', a.librdkafka, '--result', result]
        else:
            env['JAVA_PEER_BUILD_DIR'] = a.java
            cmd = [sys.executable, Path(a.java_repo or ROOT) / 'benchmarks/peers/java/run.py', 'produce', '--result', result]
    before = resource.getrusage(resource.RUSAGE_CHILDREN)
    r = subprocess.run([str(x) for x in cmd], env=env, capture_output=True, text=True, timeout=300)
    after = resource.getrusage(resource.RUSAGE_CHILDREN)
    cpu = after.ru_utime + after.ru_stime - before.ru_utime - before.ru_stime
    if client.startswith('partitionline'):
        if r.returncode: raise SystemExit(f'{client} {cell}: {r.stderr[-1500:]}')
        d = json.loads([l for l in r.stdout.splitlines() if l.startswith('{')][-1])
        return d['acked'], d['acked_rec_s'], cpu, d
    if not result.exists(): raise SystemExit(f'{client} {cell}: {r.stdout[-800:]}{r.stderr[-1500:]}')
    d = json.loads(result.read_text())
    return d['outcomes']['acknowledged'], None, cpu, d


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--kafka', required=True); p.add_argument('--partitionline', required=True)
    p.add_argument('--librdkafka', required=True); p.add_argument('--java', required=True)
    p.add_argument('--java-repo'); p.add_argument('--out', required=True)
    p.add_argument('--count', type=int, default=4_000_000); p.add_argument('--warmup', type=int, default=500_000)
    p.add_argument('--rounds', type=int, default=9); p.add_argument('--cells', default=','.join(CELLS))
    p.add_argument('--seed', type=int, default=20261231); p.add_argument('--raw')
    a = p.parse_args(); rng = random.Random(a.seed); rows = []
    for cell in a.cells.split(','):
        clients = ['partitionline', 'librdkafka', 'java']
        work = Path(tempfile.mkdtemp(prefix='producer-peers-')); broker = Broker(a.kafka, work); broker.start()
        try:
            for round_ in range(a.rounds + 1):  # round 0 warms the broker and is discarded
                order = clients[:]; rng.shuffle(order)
                for client in order:
                    topic = f'{cell}-{round_}-{client}'
                    broker.tool('kafka-topics.sh', '--create', '--topic', topic, '--partitions', str(PARTITIONS), '--replication-factor', '1')
                    acked, rate, cpu, raw = run(client, cell, topic, a, work)
                    stored = broker.end_offsets(topic)
                    if rate is None: rate = raw['measurements']['throughput']['records_per_second']
                    if acked != a.count or stored != a.count + a.warmup:
                        raise SystemExit(f'{topic}: acked {acked}, stored {stored}')
                    broker.tool('kafka-topics.sh', '--delete', '--topic', topic)
                    row = dict(cell=cell, round=round_, client=client, records_per_second=round(rate), process_cpu_seconds=round(cpu, 2))
                    print(json.dumps(row), flush=True)
                    if round_: rows.append(row)
                    if a.raw:
                        Path(a.raw).mkdir(parents=True, exist_ok=True); (Path(a.raw) / f'{topic}.json').write_text(json.dumps(raw))
                    time.sleep(1.5)
        finally:
            broker.stop(); shutil.rmtree(work, ignore_errors=True)
    Path(a.out).write_text(json.dumps(dict(count=a.count, warmup=a.warmup, rounds=a.rounds, seed=a.seed, runs=rows), indent=1) + '\n')


if __name__ == '__main__':
    main()
