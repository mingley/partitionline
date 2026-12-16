"""Check the public consumer CLI against a disposable, local Kafka 4.4.0 broker."""
import argparse
import json
from pathlib import Path
import subprocess
import tempfile
import time
import uuid

from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic


def assigned(admin, group_id, expected, child):
    deadline = time.monotonic() + 17
    last = None
    while child.poll() is None and time.monotonic() < deadline:
        time.sleep(0.15)
        try:
            lookup = admin.describe_consumer_groups([group_id], request_timeout=4)
            group = lookup[group_id].result()
        except KafkaException as exc:
            last = exc
            continue
        if group.members and group.members[0].assignment.topic_partitions:
            assert group.type.name == "CONSUMER" and group.state.name == "STABLE", group
            assert group.partition_assignor == expected, group.partition_assignor
            return
        last = group.state
    raise RuntimeError(f"group {group_id} never acquired partition 0, last result {last}")


def check(binary, address, config):
    settings = {"bootstrap.servers": address, "socket.timeout.ms": 7000}
    admin = AdminClient(settings)
    producer = Producer(settings)
    for label, use_file, requested, expected in [
        ("range", False, "range", "range"),
        ("uniform", False, "uniform", "uniform"),
        ("default", False, None, "uniform"),
        ("properties", True, None, "range"),
        ("override", True, "uniform", "uniform"),
    ]:
        name = f"assignor-{uuid.uuid4().hex[:10]}"
        admin.create_topics([NewTopic(name, 1, 1)], request_timeout=8)[name].result()
        args = [binary, "--bootstrap-server", address, "--topic", name,
                "--group-id", name, "--group-protocol", "consumer",
                "--max-messages", "1", "--reset-policy", "earliest", "--verbose"]
        if use_file:
            args.extend(["--consumer.config", config])
        if requested:
            args.extend(["--group-remote-assignor", requested])
        with subprocess.Popen(args, stdout=subprocess.PIPE, text=True) as child:
            try:
                assigned(admin, name, expected, child)
                producer.produce(name, key=b"a", value=b"remote-assignor-test", partition=0)
                assert producer.flush(5) == 0
                stdout, _ = child.communicate(timeout=14)
            finally:
                if child.poll() is None:
                    child.kill()
            assert child.returncode == 0, stdout
        events = [json.loads(s) for s in stdout.splitlines()]
        record, = [e for e in events if e["name"] == "record_data"]
        assert (record["topic"], record["partition"], record["offset"]) == (name, 0, 0)
        assert (record["key"], record["value"]) == ("a", "remote-assignor-test")
        assert events[-1]["name"] == "shutdown_complete"
        reader = Consumer({**settings, "group.id": name, "enable.auto.commit": False})
        try:
            saved, = reader.committed([TopicPartition(name, 0)], timeout=6)
            assert saved.offset == 1, saved
        finally:
            reader.close()
        print(label, expected, "verified offset 0, committed 1", flush=True)

    failure = subprocess.run([binary, "--bootstrap-server", address, "--topic", name,
                              "--group-id", name + "-invalid", "--group-protocol", "consumer",
                              "--group-remote-assignor", "nonexistent", "--max-messages", "1"],
                             capture_output=True, text=True, timeout=12, check=False)
    assert failure.returncode != 0 and "112 (UNSUPPORTED_ASSIGNOR)" in failure.stderr, failure
    print("unknown assignor rejected with error 112")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("consumer", type=Path)
    parser.add_argument("--port", default=28932, type=int)
    opts = parser.parse_args()
    if not __debug__:
        parser.error("enable Python assertions")
    with tempfile.TemporaryDirectory() as tmp:
        props = Path(tmp) / "consumer.properties"
        props.write_text("group.remote.assignor=range\n")
        check(opts.consumer.resolve(), f"127.0.0.1:{opts.port}", props)
