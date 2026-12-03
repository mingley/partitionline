"""Check RF1 snapshot and recovery using an installed operator and librdkafka."""

import argparse
import json
import select
import shutil
import socket
import subprocess
import tempfile
from contextlib import contextmanager
from pathlib import Path

from confluent_kafka import Consumer, Producer, TopicPartition, libversion
from confluent_kafka.admin import AdminClient, NewTopic


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("operator", type=Path)
    operator = str(parser.parse_args().operator.resolve())
    with tempfile.TemporaryDirectory(prefix="partitionline-rf1-") as temporary:
        root = Path(temporary)
        data = root / "original"
        with socket.socket() as reserve:
            reserve.bind(("127.0.0.1", 0))
            address = f"127.0.0.1:{reserve.getsockname()[1]}"
        settings = {"bootstrap.servers": address}

        def command(directory):
            return [operator, "serve", "--data", directory, "--listen", address,
                    "--advertise-host", "127.0.0.1", "--cluster", "snapshot-test"]

        @contextmanager
        def serve(directory):
            process = subprocess.Popen(command(directory), stdout=subprocess.PIPE, text=True)
            try:
                assert select.select([process.stdout], [], [], 10)[0], "listener startup timeout"
                assert process.stdout.readline().startswith("ready ")
                yield
            finally:
                process.terminate()
                process.wait(timeout=10)

        def checksum(directory, *extra):
            return subprocess.run([operator, "snapshot-checksum", "--data", directory, *extra],
                                  capture_output=True, text=True, timeout=10)

        def produce(value):
            producer = Producer({**settings, "enable.idempotence": False, "acks": 1,
                                 "message.timeout.ms": 4000, "compression.type": "none"})
            deliveries = []
            producer.produce("orders", value=value, partition=0,
                             on_delivery=lambda err, msg: deliveries.append((err, msg.offset())))
            assert producer.flush(6) == 0 and len(deliveries) == 1 and deliveries[0][0] is None
            return deliveries[0][1]

        with serve(data):
            admin = AdminClient(settings)
            admin.create_topics([NewTopic("orders", 2, 1)], request_timeout=5)["orders"].result(6)
            del admin
            assert produce(b"original") == 0
            assert checksum(data).returncode != 0
        first = checksum(data)
        first.check_returncode()
        digest = first.stdout.strip()
        restored = root / "restored"
        shutil.copytree(data, restored)
        checksum(restored, "--expect", digest).check_returncode()
        journal, = (restored / "partitions").glob("*.journal")
        saved = journal.rename(root / "saved")
        refused = subprocess.run(command(restored), capture_output=True, text=True, timeout=6)
        assert refused.returncode and "missing registered partition journal" in refused.stderr
        assert not journal.exists()
        saved.rename(journal)
        with serve(restored):
            consumer = Consumer({**settings, "group.id": "readback", "enable.auto.commit": False})
            try:
                part = TopicPartition("orders", 0, 0)
                assert consumer.get_watermark_offsets(part, timeout=5) == (0, 1)
                consumer.assign([part])
                message = consumer.poll(5)
                assert message and not message.error() and (message.offset(), message.value()) == (0, b"original")
            finally:
                consumer.close()
            assert produce(b"next") == 1
        latest = checksum(restored)
        latest.check_returncode()
        assert digest != latest.stdout.strip()
        # The original journal still belongs to this topic ID and has a valid header.
        shutil.copyfile(data / "partitions" / journal.name, journal)
        stale = checksum(restored, "--expect", latest.stdout.strip())
        assert stale.returncode and "checksum mismatch" in stale.stderr
        checksum(restored, "--expect", digest).check_returncode()
        print(json.dumps({"librdkafka": libversion()[0], "restored_offset": 0,
                          "restored_value": "original", "next_offset": 1,
                          "missing_journal_refused": True, "mixed_generation_refused": True}))


if __name__ == "__main__":
    main()
