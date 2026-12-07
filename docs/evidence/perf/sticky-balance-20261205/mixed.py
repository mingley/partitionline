"""Exercise an installed cooperative-sticky Rust member and a Java member on fresh Kafka 4.4."""

import argparse
from contextlib import ExitStack
import hashlib
from io import BytesIO
import json
from pathlib import Path
import struct
import subprocess
import sys
import time

from confluent_kafka import (
    ConsumerGroupTopicPartitions,
    KafkaException,
    Producer,
    TopicPartition,
)
from confluent_kafka.admin import AdminClient, NewTopic


def digest(p):
    return hashlib.sha256(p.read_bytes()).hexdigest()


def assigned(data):
    b = BytesIO(data)

    def n(fmt):
        return struct.unpack(fmt, b.read(struct.calcsize(fmt)))[0]

    ver = n(">h")
    if ver not in range(4):
        raise ValueError(f"unexpected assignment protocol version {ver}")
    pairs = []
    for _ in range(n(">i")):
        size = n(">h")
        if size < 0:
            raise ValueError("invalid topic name")
        t = b.read(size).decode()
        pairs.extend((t, n(">i")) for _ in range(n(">i")))
    size = n(">i")
    if size < -1 or size >= 0 and len(b.read(size)) != size or b.read(1):
        raise ValueError("invalid assignment user data or trailing bytes")
    if len(set(pairs)) != len(pairs):
        raise ValueError("duplicate partition within assignment")
    return sorted(pairs)


def check(args):
    sys.path.insert(
        0, str(args.repo / "docs/evidence/perf/group-subscription-20261204")
    )
    from live import CONFIG, free_ports, line, server, subscription, wait_ready

    root = args.output
    root.mkdir(exist_ok=False, parents=True)
    topics = ("owned-a", "owned-b")
    all_parts = {(t, p) for t in topics for p in range(4)}
    out = dict(
        rust_sha256=digest(args.rust),
        java_class_sha256=digest(args.driver / "TransferMember.class"),
        kafka_clients_sha256=digest(args.kafka / "libs/kafka-clients-4.4.0.jar"),
        coordinator_snapshots={},
        phase_changes=[],
        writes=[],
        group=args.group,
        first_member=args.first,
        status="running",
    )

    def save():
        (root / "observations.json").write_text(json.dumps(out, indent=2) + "\n")

    def stage(s):
        print(args.group, s, flush=True)
        out["phase"] = s
        save()

    def launch(stack, command, name):
        log = stack.enter_context((root / (name + ".log")).open("w"))
        proc = subprocess.Popen(
            command,
            text=True,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=log,
        )
        stack.callback(proc.wait)
        stack.callback(lambda: proc.kill() if proc.poll() is None else None)
        stack.callback(proc.stdout.close)
        stack.callback(proc.stdin.close)
        return proc

    def send(proc, command):
        proc.stdin.write(command + "\n")
        proc.stdin.flush()

    from coordinator import start, relocate, wire_versions

    replicated = getattr(args, "relocate", False)
    out["replication_factor"] = 2 if replicated else 1
    try:
        stage("starting fresh Apache broker fixture")
        with ExitStack() as stack:
            addr = start(
                stack,
                root,
                args.kafka,
                replicated,
                CONFIG,
                free_ports,
                server,
                wait_ready,
                args.repo,
            )
            admin = AdminClient({"bootstrap.servers": addr})
            for fut in admin.create_topics(
                [NewTopic(t, 4, out["replication_factor"]) for t in topics],
                request_timeout=20,
            ).values():
                fut.result()
            producer = Producer(
                {"bootstrap.servers": addr, "acks": "all", "enable.idempotence": True}
            )

            def seed(topic, partitions, offsets, marker=False):
                expected = sorted((topic, p, n) for p in partitions for n in offsets)
                actual = []

                def on_ack(err, msg):
                    actual.append(
                        [
                            msg.topic(),
                            msg.partition(),
                            msg.offset(),
                            str(err) if err else None,
                        ]
                    )

                for t, p, n in expected:
                    key = f"returned/{p}/{n}" if marker else f"{p}/{n}"
                    producer.produce(
                        t,
                        partition=p,
                        key=key.encode(),
                        value=f"{t}/{key}".encode(),
                        on_delivery=on_ack,
                    )
                if producer.flush(10) or sorted(actual) != [
                    [*v, None] for v in expected
                ]:
                    raise ValueError("writer did not acknowledge the planned offsets")
                out["writes"].extend(actual)
                save()

            def offsets(partitions):
                wanted = [TopicPartition(t, p) for t, p in sorted(partitions)]
                result = admin.list_consumer_group_offsets(
                    [ConsumerGroupTopicPartitions(args.group, wanted)],
                    request_timeout=3,
                )[args.group].result()
                return {
                    (v.topic, v.partition): v.offset for v in result.topic_partitions
                }

            java_cmd = [
                "taskset",
                "-c",
                "3",
                "java",
                "-Xms32m",
                "-Xmx128m",
                "-XX:ActiveProcessorCount=1",
                "-cp",
                f"{args.driver}:{args.kafka}/libs/*",
                "TransferMember",
                addr,
                args.group,
                args.first,
            ]
            java = launch(stack, java_cmd, "java")
            if line(java) != "READY":
                raise RuntimeError("Java failed to initialize")

            def state(tag, wanted, peers, timeout=30):
                deadline = time.monotonic() + timeout
                seen = None
                while time.monotonic() < deadline:
                    for peer in peers:
                        if peer.poll() is not None:
                            raise RuntimeError(
                                f"{tag} member exited with {peer.returncode}"
                            )
                    try:
                        groups = admin.list_groups(group=args.group, timeout=2)
                    except KafkaException:
                        time.sleep(0.05)
                        continue
                    if len(groups) != 1:
                        time.sleep(0.05)
                        continue
                    group = groups[0]
                    members = {}
                    if (
                        group.state == "Stable"
                        and group.protocol == "cooperative-sticky"
                    ):
                        for m in group.members:
                            peer = "java" if m.client_id == "paired-java" else "rust"
                            if peer in members:
                                raise ValueError(
                                    "duplicate implementation in coordinator response"
                                )
                            wire = subscription(m.metadata)
                            members[peer] = dict(
                                client_id=m.client_id,
                                id=m.id,
                                topics=wire["topics"],
                                owned=wire["owned"],
                                generation=wire["generation"],
                                user_data=wire["user_data"],
                                subscription_hex=wire["hex"],
                                assigned=assigned(m.assignment),
                                assignment_hex=m.assignment.hex(),
                            )
                    signature = [
                        group.state,
                        [[p, m["assigned"]] for p, m in sorted(members.items())],
                    ]
                    if signature != seen:
                        out["phase_changes"].append([tag, signature])
                        seen = signature
                        save()
                    if wanted(members):
                        out["coordinator_snapshots"][tag] = members
                        save()
                        return members
                    time.sleep(0.1)
                raise TimeoutError(
                    f"{tag} did not stabilize before deadline; last={seen}"
                )

            a = {("owned-a", p) for p in range(4)}

            def one(ma, parts):
                return set(ma) == {"rust"} and set(ma["rust"]["assigned"]) == parts

            b = all_parts - a
            if args.first == "java-first":
                state(
                    "java_started_first",
                    lambda ma: set(ma) == {"java"} and set(ma["java"]["assigned"]) == b,
                    [java],
                )
            seed("owned-a", range(4), range(4))
            rust = launch(
                stack, ["taskset", "-c", "0", args.rust, addr, args.group], "rust"
            )
            message = line(rust).split()
            if (
                len(message) != 3
                or message[0] != "OWN"
                or int(message[1]) >= int(message[2])
            ):
                raise ValueError("Rust failed to commit and rejoin initially")
            out["initial_rust_generations"] = list(map(int, message[1:]))
            stage("Rust owns and has committed all four A partitions")
            if args.first == "java-first":
                state(
                    "initial",
                    lambda ma: (
                        set(ma) == {"rust", "java"}
                        and set(ma["rust"]["assigned"]) == a
                        and set(ma["java"]["assigned"]) == b
                    ),
                    [rust, java],
                )
            else:
                state("initial", lambda ma: one(ma, a), [rust])
            if offsets(a) != {p: 4 for p in a}:
                raise ValueError("initial offsets differ")
            moves_started = time.monotonic_ns()
            send(java, "start")
            send(rust, "extend")
            stage("waiting for a disjoint two-member assignment")

            def mixed(ma):
                if set(ma) != {"rust", "java"}:
                    return False
                aj = set(ma["java"]["assigned"])
                ar = set(ma["rust"]["assigned"])
                return bool(aj) and aj <= a and not (aj & ar) and aj | ar == all_parts

            ma = state("mixed", mixed, [rust, java])
            out["observed_mixed_ns"] = time.monotonic_ns() - moves_started
            if replicated:
                stage("moving the offsets leader while both members continue polling")
                out["coordinator_move"] = relocate(args.kafka, root, addr, args.group)
                save()
                admin = AdminClient({"bootstrap.servers": addr})
                ma = state("relocated", mixed, [rust, java])
                if offsets(a) != {p: 4 for p in a}:
                    raise ValueError("commits changed during coordinator movement")
            moved = sorted(p for _, p in ma["java"]["assigned"])
            out["moved_partitions"] = moved
            seed("owned-a", moved, range(4, 6))
            expected_a = {pair: 6 if pair[1] in moved else 4 for pair in a}
            stage("verifying Java resumes exactly at Rust commits")
            deadline = time.monotonic() + 20
            while offsets(a) != expected_a:
                if java.poll() is not None or rust.poll() is not None:
                    raise RuntimeError("member exited during Java transfer")
                if time.monotonic() >= deadline:
                    raise TimeoutError("Java did not advance the exact moved offsets")
                time.sleep(0.1)
            return_started = time.monotonic_ns()
            send(java, "finish")
            if line(java) != f"DONE {len(moved) * 2}" or java.wait(timeout=10) != 0:
                raise ValueError("wrong Java record count or exit")
            stage("waiting for Rust to regain the former Java assignment")
            state("returned", lambda ma: one(ma, all_parts), [rust])
            out["observed_return_ns"] = time.monotonic_ns() - return_started
            for (t, p), n in sorted(expected_a.items()):
                seed(t, [p], [n], marker=True)
            seed("owned-b", range(4), range(4))
            markers = [line(rust) for _ in range(4)]
            if markers != [f"MARK {p} {expected_a[('owned-a', p)]}" for p in range(4)]:
                raise ValueError(f"Rust resumed at wrong offsets: {markers}")
            out["return_markers"] = markers
            if line(rust) != "DONE" or rust.wait(timeout=10) != 0:
                raise ValueError("Rust failed after acquiring committed partitions")
            final = {
                **{p: n + 1 for p, n in expected_a.items()},
                **{("owned-b", p): 4 for p in range(4)},
            }
            got = offsets(all_parts)
            if got != final:
                raise ValueError(f"final offsets differ, got {got}")
            out["final_commits"] = [[t, p, n] for (t, p), n in sorted(got.items())]
            out["verified_records"] = 36 + 2 * len(moved)
            if replicated:
                out["wire_versions"] = wire_versions(root, ma)
            out["status"] = "passed"
            stage("complete")
    except Exception as exc:
        out["status"] = "failed"
        out["error"] = f"{type(exc).__name__}: {exc}"
        save()
        raise


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    for arg in ("repo", "kafka", "rust", "driver", "output"):
        p.add_argument("--" + arg, required=True, type=lambda x: Path(x).resolve())
    p.add_argument("--first", required=True, choices=("rust-first", "java-first"))
    p.add_argument("--group", required=True)
    p.add_argument(
        "--relocate",
        action="store_true",
        help="run a fresh RF2 cluster and elect a new offsets leader during the transfer",
    )
    check(p.parse_args())
