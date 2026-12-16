"""Run two fresh local Kafka installations with three persistent Admin readers."""
import csv
import itertools
import os
from pathlib import Path
import random
import socket
import subprocess
import time
import uuid
import base64

K = Path(os.environ["K"]).resolve()
CPU = os.environ.get("CLIENT_CPU", "0")
BROKER_CPU = os.environ.get("BROKER_CPUS", "1,2")
JAVA = ["java", "-XX:ActiveProcessorCount=1", "-Xms128m", "-Xmx128m",
        "-cp", f".:{K}/libs/*", "BatchAdmin"]
CLOCK = time.monotonic_ns
N = 16
WARMUP = 120
PERIOD = 10_000_000
READERS = ["before", "after", "java"]


def stop(child):
    if child.poll() is None:
        child.terminate()
        try:
            child.wait(timeout=15)
        except subprocess.TimeoutExpired:
            child.kill()
            child.wait()
            raise


def experiment(trial, out):
    work = Path(f"run-{trial}").resolve()
    work.mkdir()
    with socket.socket() as c, socket.socket() as b:
        c.bind(("127.0.0.1", 0))
        b.bind(("127.0.0.1", 0))
        controller = "127.0.0.1:%d" % c.getsockname()[1]
        port = b.getsockname()[1]
    addr = f"127.0.0.1:{port}"
    config = work / "server.properties"
    config.write_text(f"""process.roles=broker,controller
node.id=1
controller.quorum.bootstrap.servers={controller}
listeners=PLAINTEXT://{addr},CONTROLLER://{controller}
advertised.listeners=PLAINTEXT://{addr}
inter.broker.listener.name=PLAINTEXT
controller.listener.names=CONTROLLER
listener.security.protocol.map=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT
log.dirs={work}/data
num.network.threads=2
num.io.threads=2
default.replication.factor=1
min.insync.replicas=1
offsets.topic.replication.factor=1
offsets.topic.num.partitions=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
auto.create.topics.enable=false
log.flush.interval.messages=1
log.index.size.max.bytes=1048576
""")
    env = dict(os.environ, LOG_DIR=str(work / "logs"),
               KAFKA_HEAP_OPTS="-Xms384m -Xmx384m -XX:ActiveProcessorCount=2")
    cid = base64.urlsafe_b64encode(uuid.uuid4().bytes).decode().rstrip("=")
    prefix = ["taskset", "-c", BROKER_CPU]
    children = {}
    with (work / "kafka.log").open("w") as log:
        subprocess.run(prefix + [K / "bin/kafka-storage.sh", "format", "--standalone",
                                 "-t", cid, "-c", config], check=True, env=env,
                       stdout=log, stderr=subprocess.STDOUT, timeout=30)
        server = subprocess.Popen(prefix + [K / "bin/kafka-server-start.sh", config],
                                  env=env, stdout=log, stderr=subprocess.STDOUT)
        try:
            for _ in range(300):
                if server.poll() is not None:
                    raise RuntimeError("broker exited")
                try:
                    with socket.create_connection(("127.0.0.1", port), timeout=0.1):
                        break
                except OSError:
                    time.sleep(0.1)
            else:
                raise TimeoutError("broker startup")
            subprocess.run(JAVA + [addr, "seed"], check=True, timeout=90, stderr=log)
            for name in READERS:
                cmd = JAVA + [addr, "read"] if name == "java" else [f"./{name}", addr]
                children[name] = subprocess.Popen(["taskset", "-c", CPU] + cmd, stdin=subprocess.PIPE,
                                                  stdout=subprocess.PIPE, stderr=log)
            run_blocks(trial, children, out)
            for child in children.values():
                child.stdin.close()
                if child.wait(timeout=30):
                    raise RuntimeError("reader failed")
        finally:
            for child in children.values():
                stop(child)
            stop(server)


def run_blocks(trial, children, out):
    rng = random.Random(707 + trial)
    for phase in ("warmup", "serial", "fixed"):
        orders = list(itertools.permutations(READERS)) * 4
        rng.shuffle(orders)
        if phase == "warmup":
            orders = orders[:1]
        for block, order in enumerate(orders):
            for position, name in enumerate(order):
                child = children[name]
                start = CLOCK()
                samples = []
                for i in range(WARMUP if phase == "warmup" else N):
                    target = start + PERIOD * i if phase == "fixed" else CLOCK()
                    if phase == "fixed":
                        remaining = target - CLOCK()
                        if remaining > 0:
                            time.sleep(remaining / 1e9)
                    sent = CLOCK()
                    child.stdin.write(b"go\n")
                    child.stdin.flush()
                    elapsed = int(child.stdout.readline())
                    end = CLOCK()
                    if not 0 < elapsed <= end - sent:
                        raise ValueError("invalid duration")
                    samples.append((trial, phase, block, position, name, i, target - start,
                                    sent - start, elapsed, end - start))
                out.writerows(samples)
        print(f"Trial {trial} finished {phase}", flush=True)


if __name__ == "__main__":
    subprocess.run(["java", "com.sun.tools.javac.Main", "-Xlint:all", "-Werror",
                    "-cp", f"{K}/libs/kafka-clients-4.4.0.jar", "BatchAdmin.java"], check=True)
    with open("raw.csv", "x") as f:
        rows = csv.writer(f, lineterminator="\n")
        rows.writerow(["trial", "phase", "block", "position", "reader", "call",
                       "target_ns", "sent_ns", "api_ns", "verified_ns"])
        for trial in (0, 1):
            experiment(trial, rows)
            f.flush()
