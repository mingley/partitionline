"""Check broker identity negotiation using the pinned, local Apache Kafka 4.4.0 distribution."""
from contextlib import contextmanager
from pathlib import Path
import hashlib
import os
import re
import socket
import subprocess
import sys
import time
import zipfile

K = Path(os.environ["K"]).resolve()
HERE = Path(__file__).resolve().parent
CLIENTS = K / "libs/kafka-clients-4.4.0.jar"
CLUSTER = "mO0UQ8LETd2iIiFVeXo2Fw"
NODE = "7"
JAVA = ["java", "-Xmx128m", "-XX:ActiveProcessorCount=2", "-cp", f".:{K}/libs/*"]


def compile_peers():
    if hashlib.sha256(CLIENTS.read_bytes()).hexdigest() != "9e4514622675f9b24c83373d0d5b35dd7a4dba34bad69762fe90a9e54cfb71de":
        raise ValueError("unexpected kafka-clients jar")
    with zipfile.ZipFile(CLIENTS) as sdk:
        for name in ("ApiVersionsRequest", "ApiVersionsResponse"):
            data = sdk.read("common/message/" + name + ".json")
            print(name, hashlib.sha256(data).hexdigest())
    subprocess.run(["java", "com.sun.tools.javac.Main", "-Xlint:all", "-Werror",
                    "-cp", CLIENTS, "-d", ".", HERE / "ApiVersionsProbe.java",
                    HERE / "Discovery.java"], check=True)


def address():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return "127.0.0.1:%d" % sock.getsockname()[1]


@contextmanager
def broker(label, binary=None):
    root = Path(label).resolve()
    root.mkdir()
    addr = address()
    env = dict(os.environ, TOKIO_WORKER_THREADS="1", LOG_DIR=str(root / "logs"),
               KAFKA_HEAP_OPTS="-Xms384m -Xmx384m -XX:ActiveProcessorCount=2")
    with (root / "broker.log").open("w") as log:
        if binary is not None:
            cmd = [binary, "serve", "--data", root / "data", "--listen", addr, "--cluster",
                   CLUSTER, "--broker-id", NODE, "--advertise-host", "127.0.0.1"]
        else:
            controller = address()
            while controller == addr:
                controller = address()
            config = root / "server.properties"
            config.write_text(f"""process.roles=broker,controller
node.id={NODE}
controller.quorum.bootstrap.servers={controller}
listeners=PLAINTEXT://{addr},CONTROLLER://{controller}
advertised.listeners=PLAINTEXT://{addr}
inter.broker.listener.name=PLAINTEXT
controller.listener.names=CONTROLLER
listener.security.protocol.map=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT
log.dirs={root}/data
num.network.threads=2
num.io.threads=2
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
auto.create.topics.enable=false
""")
            subprocess.run([K / "bin/kafka-storage.sh", "format", "--standalone", "-t",
                            CLUSTER, "-c", config], env=env, stdout=log, stderr=log,
                           check=True, timeout=30)
            cmd = [K / "bin/kafka-server-start.sh", config]
        proc = subprocess.Popen(cmd, env=env, stdout=log, stderr=log)
        try:
            for _ in range(400):
                if proc.poll() is not None:
                    raise RuntimeError(root / "broker.log")
                try:
                    with socket.create_connection(("127.0.0.1", int(addr.split(":")[1])), timeout=1):
                        break
                except OSError:
                    time.sleep(.05)
            else:
                raise TimeoutError(addr)
            yield addr
        finally:
            proc.terminate()
            try:
                proc.wait(15)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
                raise


def check_trace(label):
    expected = []
    for role in ("admin", "producer", "consumer"):
        for destination in ("-1", NODE):
            known = destination == NODE and role != "admin"
            for version in ("54" if label == "before" else "5"):
                expected.append((version, role, destination, repr(CLUSTER) if known else "null",
                                 NODE if known else "-1"))
    # For v4 the log contains the in-memory object. Only v5 serializes the IDs.
    requests = [line for line in Path(label + ".trace").read_text().splitlines()
                if "Sending API_VERSIONS request" in line]
    pattern = re.compile(r"apiVersion=(\d+), clientId=verify-(\w+),.*? to node (-?\d+): "
                         r".+clusterId=([^,]+), nodeId=(-?\d+)\)")
    observed = [pattern.search(line).groups() for line in requests]
    if observed != expected:
        raise AssertionError((label, observed))
    Path(label + ".requests").write_text("".join(line + "\n" for line in requests))
    print(label, len(requests), "ApiVersions requests verified", flush=True)


def verify(label, binary):
    with broker(label, binary) as addr:
        args = [addr, CLUSTER, NODE]
        print(label, addr, flush=True)
        opts = ["legacy"] if label == "before" else []
        subprocess.run(JAVA + ["ApiVersionsProbe", *args, *opts], check=True, timeout=20)
        with open(label + ".trace", "w") as log:
            subprocess.run(JAVA + ["-Dlog4j2.configurationFile=" + str(HERE / "trace.properties"),
                                   "Discovery", *args], stderr=log, check=True, timeout=25)
        check_trace(label)
        if label == "apache" and len(sys.argv) == 4:
            subprocess.run([Path(sys.argv[3]).resolve(), addr], check=True, timeout=60)


if __name__ == "__main__":
    compile_peers()
    verify("before", Path(sys.argv[1]).resolve())
    verify("after", Path(sys.argv[2]).resolve())
    verify("apache", None)
