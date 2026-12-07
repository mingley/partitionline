"""Start an isolated Apache fixture and move its group coordinator between two live brokers."""

import json
import os
import subprocess
import sys
import time

from confluent_kafka import KafkaException
from confluent_kafka.admin import AdminClient


def start(
    stack, root, kafka, replicated, config_file, free_ports, server, wait_ready, repo
):
    port, controller, other, front, peer_front = free_ports()
    if replicated:
        proxy = repo / "docs/evidence/perf/admin-offset-list-20261204/trace_proxy.py"
        for index, listen, physical, cpu in [
            (1, front, port, 2),
            (2, peer_front, other, 1),
        ]:
            proc = stack.enter_context(
                server(
                    [
                        sys.executable,
                        "-B",
                        proxy,
                        str(listen),
                        str(physical),
                        root / f"wire-{index}.jsonl",
                    ],
                    root / f"proxy-{index}.log",
                    cpu,
                )
            )
            wait_ready(f"127.0.0.1:{listen}", proc)
    address = f"127.0.0.1:{port}"
    bootstrap = f"127.0.0.1:{front}" if replicated else address
    settings = dict(
        line.split("=", 1) for line in config_file.read_text().splitlines() if line
    )
    settings.update(
        {
            "controller.quorum.bootstrap.servers": f"127.0.0.1:{controller}",
            "listeners": f"PLAINTEXT://{address},CONTROLLER://127.0.0.1:{controller}",
            "advertised.listeners": f"PLAINTEXT://{bootstrap}",
            "log.dirs": str(root / "data"),
            "offsets.topic.num.partitions": "1",
            "group.initial.rebalance.delay.ms": "0",
            "log.index.size.max.bytes": "1048576",
        }
    )
    replicas = 2 if replicated else 1
    for name in (
        "default.replication.factor",
        "min.insync.replicas",
        "offsets.topic.replication.factor",
        "transaction.state.log.replication.factor",
        "transaction.state.log.min.isr",
    ):
        settings[name] = str(replicas)
    os.environ["KAFKA_HEAP_OPTS"] = "-Xms160m -Xmx256m"
    storage = kafka / "bin/kafka-storage.sh"
    cluster = subprocess.check_output([storage, "random-uuid"], text=True).strip()

    def node(props, values, standalone, cpu):
        props.write_text("".join(f"{k}={v}\n" for k, v in values.items()))
        subprocess.run(
            [
                storage,
                "format",
                *(["--standalone"] if standalone else []),
                "--config",
                props,
                "--cluster-id",
                cluster,
            ],
            check=True,
            stdout=subprocess.DEVNULL,
        )
        return stack.enter_context(
            server(
                [kafka / "bin/kafka-server-start.sh", props],
                props.with_suffix(".log"),
                cpu,
            )
        )

    first = node(root / "server.properties", settings, True, 2)
    wait_ready(address, first)
    if replicated:
        peer = f"127.0.0.1:{other}"
        settings.update(
            {
                "process.roles": "broker",
                "node.id": "2",
                "listeners": f"PLAINTEXT://{peer}",
                "advertised.listeners": f"PLAINTEXT://127.0.0.1:{peer_front}",
                "log.dirs": str(root / "peer-data"),
            }
        )
        second = node(root / "peer.properties", settings, False, 1)
        wait_ready(peer, second)
        admin = AdminClient({"bootstrap.servers": address})
        limit = time.monotonic() + 20
        while set(admin.list_topics(timeout=3).brokers) != {1, 2}:
            if time.monotonic() >= limit:
                raise TimeoutError("both owned brokers did not register")
            time.sleep(0.15)
    return bootstrap


def relocate(kafka, root, address, group):
    def snapshot():
        # Isolate discovery from the observer's cached pre-election coordinator.
        # Existing Rust and Java group members keep their original connections.
        admin = AdminClient({"bootstrap.servers": address})
        md = admin.list_topics(timeout=4)
        offsets = md.topics["__consumer_offsets"].partitions[0]
        desc = admin.describe_consumer_groups([group], request_timeout=4)[group].result(
            5
        )
        return {
            "coordinator": desc.coordinator.id,
            "offsets_leader": offsets.leader,
            "replicas": list(offsets.replicas),
            "isr": sorted(offsets.isrs),
            "data_isr": {
                t: {p: sorted(part.isrs) for p, part in md.topics[t].partitions.items()}
                for t in ("owned-a", "owned-b")
            },
            "members": sorted(m.member_id for m in desc.members),
        }

    def wait(stage, predicate):
        end = time.monotonic() + 25
        previous = None
        while True:
            try:
                observed = snapshot()
            except (KeyError, KafkaException) as exc:
                observed = {"error": str(exc)}
            if observed != previous:
                with (root / "placement.jsonl").open("a") as log:
                    print(json.dumps({"stage": stage, **observed}), file=log)
                previous = observed
            if "error" not in observed and predicate(observed):
                return observed
            if time.monotonic() >= end:
                raise TimeoutError(
                    f"{stage} did not converge; last observation {observed}"
                )
            time.sleep(0.15)

    def complete(s):
        return (
            s["coordinator"] == s["offsets_leader"]
            and s["coordinator"] in (1, 2)
            and set(s["replicas"]) == {1, 2}
            and s["isr"] == [1, 2]
            and len(s["members"]) == 2
            and all(
                len(parts) == 4 and all(isr == [1, 2] for isr in parts.values())
                for parts in s["data_isr"].values()
            )
        )

    before = wait("initial placement", complete)
    old = before["offsets_leader"]
    new = 3 - old
    plan = root / "preferred-replica.json"
    plan.write_text(
        json.dumps(
            {
                "version": 1,
                "partitions": [
                    {
                        "topic": "__consumer_offsets",
                        "partition": 0,
                        "replicas": [new, old],
                    }
                ],
            }
        )
        + "\n"
    )
    with (root / "election.log").open("w") as log:
        subprocess.run(
            [
                kafka / "bin/kafka-reassign-partitions.sh",
                "--bootstrap-server",
                address,
                "--reassignment-json-file",
                plan,
                "--execute",
            ],
            check=True,
            stdout=log,
            stderr=subprocess.STDOUT,
            timeout=35,
        )
        wait(
            "replica order",
            lambda s: s["replicas"] == [new, old] and s["isr"] == [1, 2],
        )
        subprocess.run(
            [
                kafka / "bin/kafka-leader-election.sh",
                "--bootstrap-server",
                address,
                "--election-type",
                "preferred",
                "--topic",
                "__consumer_offsets",
                "--partition",
                "0",
            ],
            check=True,
            stdout=log,
            stderr=subprocess.STDOUT,
            timeout=35,
        )
    after = wait(
        "elected coordinator", lambda s: complete(s) and s["coordinator"] == new
    )
    return {"before": before, "after": after}


def wire_versions(root, members):
    """Read correlated replies to real member requests on both advertised broker listeners."""
    identities = {m["client_id"]: peer for peer, m in members.items()}
    report = {peer: {} for peer in members}
    for index in (1, 2):
        for line in (root / f"wire-{index}.jsonl").read_text().splitlines():
            row = json.loads(line)
            if row["kind"] != "reply" or row["client_id"] not in identities:
                continue
            peer = identities[row["client_id"]]
            key = str(row["key"])
            counts = (
                report[peer].setdefault(key, {}).setdefault(str(row["version"]), {})
            )
            counts[str(index)] = counts.get(str(index), 0) + 1
    for peer, requests in report.items():
        if not {"8", "11", "14"} <= requests.keys():
            raise ValueError(
                f"missing correlated Commit, Join or Sync replies for {peer}"
            )
    return report
