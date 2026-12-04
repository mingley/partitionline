"""Add one byte-verified 32-partition history to a copy of the long RF1/Apache seeds."""
import argparse
import collections
import json
from pathlib import Path
import sys
import time

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "capped-consumer-20261204"))
from wire import serve_copies

import runpy
single = runpy.run_path(str(HERE.parent / "rf1-catchup-20261204/prepare.py"))
PARTITIONS = 32
DEPTH = 1024
BATCH = 64
TOPIC = "multipart-drain"


def populate(address, timestamp, partitions=PARTITIONS, depth=DEPTH):
    admin = AdminClient({"bootstrap.servers": address})
    admin.create_topics([NewTopic(TOPIC, partitions, 1)])[TOPIC].result(30)
    producer = Producer({"bootstrap.servers": address, "acks": 1, "enable.idempotence": False,
                         "retries": 0, "max.in.flight.requests.per.connection": 1,
                         "compression.type": "none", "linger.ms": 100, "batch.num.messages": BATCH})
    seen = [0] * partitions

    def receipt(error, message):
        p = message.partition()
        if (error or not 0 <= p < partitions or message.offset() != seen[p]
                or message.value() != str(p * depth + seen[p]).encode("ascii")):
            raise ValueError(f"invalid receipt for partition {p}: {error}")
        seen[p] += 1

    for start in range(0, depth, BATCH):
        for p in range(partitions):
            for offset in range(start, start + BATCH):
                value = str(p * depth + offset).encode("ascii")
                producer.produce(TOPIC, partition=p, value=value, timestamp=timestamp + start,
                                 on_delivery=receipt)
        if producer.flush(45):
            raise TimeoutError("multipart write did not finish")
    if seen != [depth] * partitions:
        raise ValueError(f"incomplete partition receipts: {seen}")
    return seen


def verify(work, partitions=PARTITIONS, depth=DEPTH):
    files = collections.defaultdict(dict)
    for path in (work / "rf1-data/partitions").glob("*.journal"):
        prefix, partition = path.stem.rsplit("-", 1)
        files[prefix][int(partition)] = path
    journals, = (by_id for by_id in files.values() if set(by_id) == set(range(partitions)))
    result = {}
    for p in range(partitions):
        rf1 = single["layout"](single["entries"](journals[p]))
        segments = sorted((work / "apache-data" / f"{TOPIC}-{p}").glob("*.log"))
        apache = single["layout"](path.read_bytes() for path in segments)
        if rf1 != apache or rf1["records"] != depth or rf1["batch_sizes"] != {BATCH: depth // BATCH}:
            raise ValueError(f"partition {p} differs: {rf1}, {apache}")
        result[str(p)] = {"records": rf1["records"], "bytes": rf1["bytes"], "sha256": rf1["sha256"]}
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("results", "output", "operator", "kafka"):
        parser.add_argument("--" + name, type=Path, required=True)
    for name in ("broker-cpu", "client-cpu"):
        parser.add_argument("--" + name, type=int, required=True)
    parser.add_argument("--partitions", type=int, default=PARTITIONS)
    parser.add_argument("--records-per-partition", type=int, default=DEPTH)
    args = parser.parse_args()
    if args.partitions <= 0 or args.records_per_partition <= 0 or args.records_per_partition % BATCH:
        parser.error("use a positive partition count and a positive multiple of 64 records per partition")
    if json.loads(json.dumps(single["verify_stopped"](args.results))) != json.loads((args.results / "layout.json").read_text()):
        raise ValueError("source history identity differs")
    timestamp = int(time.time() * 1000) - 60000
    with serve_copies(args) as (addresses, _processes):
        receipts = {peer: populate(addr, timestamp, args.partitions, args.records_per_partition) for peer, addr in addresses.items()}
    single["save"](args.output / "receipts.json", {"timestamp_ms": timestamp, "records_by_partition": receipts})
    single["save"](args.output / "layout.json", verify(args.output, args.partitions, args.records_per_partition))
