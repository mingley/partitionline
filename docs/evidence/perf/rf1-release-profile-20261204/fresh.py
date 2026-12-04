"""Compare fresh Java-produced histories on Apache and both RF1 release builds."""
import argparse
import contextlib
import json
import os
from pathlib import Path
import runpy
import subprocess
import sys
import time

from confluent_kafka import libversion
from confluent_kafka.admin import AdminClient, NewTopic

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "rf1-fetch-readback-20261203"))
from compare import CONFIG, broker, free_ports, original, server, wait_ready

# Two balanced three-round blocks. Every peer occupies every position twice.
ORDERS = (("apache", "before", "candidate"), ("before", "candidate", "apache"), ("candidate", "apache", "before"),
          ("candidate", "before", "apache"), ("before", "apache", "candidate"), ("apache", "candidate", "before"))


def orders_for_phase(phase):
    """Keep six distinct orders and rotate each peer's position across three fresh starts."""
    if phase not in range(3):
        raise ValueError("order phase must be 0, 1 or 2")
    return tuple(order[phase:] + order[:phase] for order in ORDERS)


def run(args):
    work = args.output.resolve()
    work.mkdir(parents=True, exist_ok=False)
    java_tools = args.kafka.resolve() / "bin"
    ports = free_ports()
    addresses = {name: f"127.0.0.1:{ports[i]}" for i, name in enumerate(("apache", "before", "candidate"))}
    settings = CONFIG.read_text().replace("28932", str(ports[0])).replace("28933", str(ports[3]))
    properties = work / "server.properties"
    properties.write_text(settings.replace("./apache-data", str(work / "apache-data")))
    os.sched_setaffinity(0, {args.client_cpu})
    os.environ.update(KAFKA_HEAP_OPTS="-Xms192m -Xmx256m", TOKIO_WORKER_THREADS="1")
    storage = java_tools / "kafka-storage.sh"
    cluster = subprocess.check_output([storage, "random-uuid"], text=True).strip()
    subprocess.run([storage, "format", "--standalone", "--config", properties, "--cluster-id", cluster],
                   check=True, stdout=subprocess.DEVNULL)
    rows = []
    with contextlib.ExitStack() as stack:
        processes = {"apache": stack.enter_context(server([java_tools / "kafka-server-start.sh", properties],
                                                          work / "apache.log", args.broker_cpu))}
        subprocess.run([java_tools / "kafka-topics.sh", "--bootstrap-server", addresses["apache"], "--list"],
                       check=True, timeout=45, stdout=subprocess.DEVNULL)
        for name, binary in (("before", args.before), ("candidate", args.candidate)):
            processes[name] = stack.enter_context(broker(binary.resolve(), work / f"{name}-data", addresses[name],
                                                        args.broker_cpu, work / f"{name}.log"))
            wait_ready(addresses[name], processes[name])
        for repeat, order in enumerate(orders_for_phase(args.order_phase)):
            for position, peer in enumerate(order):
                address, topic = addresses[peer], f"fresh-rf1-{repeat}"
                admin = AdminClient({"bootstrap.servers": address})
                admin.create_topics([NewTopic(topic, 1, 1)], request_timeout=10)[topic].result(12)
                del admin
                # Same producer, settings, record count and verifier as the original readback.
                cmd = [java_tools / "kafka-producer-perf-test.sh", "--bootstrap-server", address, "--topic", topic,
                       "--num-records", "4500", "--warmup-records", "500", "--throughput", "1000",
                       "--payload-monotonic", "--reporting-interval", "60000", "--command-property", "acks=1",
                       "enable.idempotence=false", "batch.size=0", "linger.ms=0", "compression.type=none",
                       "max.in.flight.requests.per.connection=1", "retries=0", "delivery.timeout.ms=30000"]
                pid = processes[peer].pid
                before = original.process_usage(pid)
                start = time.monotonic()
                result = subprocess.run(cmd, text=True, capture_output=True, timeout=75)
                elapsed = time.monotonic() - start
                after = original.process_usage(pid)
                (work / f"produce-{repeat}-{peer}.log").write_text(result.stdout + result.stderr)
                result.check_returncode()
                scan = original.readback(address, topic, 4500)
                rows.append(dict(scan, repeat=repeat, position=position, peer=peer, topic=topic,
                                 order_phase=args.order_phase,
                                 tool_output=result.stdout.splitlines(), librdkafka=libversion()[0],
                                 producer_process_s=round(elapsed, 3),
                                 broker_produce_cpu_s=(after[0] - before[0]) / os.sysconf("SC_CLK_TCK"),
                                 broker_rss_after_produce_kib=after[1]))
                (work / "fresh-trials.json").write_text(json.dumps(rows, indent=2) + "\n")
        if any(process.poll() is not None for process in processes.values()):
            raise RuntimeError("a broker exited before the fresh comparison finished")
    layout = runpy.run_path(str(HERE.parent / "rf1-fetch-readback-20261203/batch_layout.py"))["report"]
    result = {name: layout(work / f"{name}-data", work / "apache-data", "fresh-rf1-")["rf1"]
              for name in ("before", "candidate")}
    result["apache"] = layout(work / "candidate-data", work / "apache-data", "fresh-rf1-")["apache"]
    (work / "layout.json").write_text(json.dumps(result, indent=2) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ("kafka", "before", "candidate", "output"):
        parser.add_argument("--" + arg, type=Path, required=True)
    parser.add_argument("--broker-cpu", type=int, required=True)
    parser.add_argument("--client-cpu", type=int, required=True)
    parser.add_argument("--order-phase", type=int, choices=range(3), default=0,
                        help="rotate the first measured peer across fresh starts (0 preserves the historical order)")
    args = parser.parse_args()
    if not __debug__ or args.client_cpu == args.broker_cpu or not {args.client_cpu, args.broker_cpu}.issubset(os.sched_getaffinity(0)):
        parser.error("enable assertions and select two available CPUs")
    run(args)
