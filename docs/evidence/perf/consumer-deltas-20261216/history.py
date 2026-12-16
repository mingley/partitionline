"""Seed fresh private brokers and verify the stopped RF1 and Kafka logs."""

from pathlib import Path
import hashlib
import struct

BATCHES = {"delta-large": 16_384, "delta-small": 64}
COUNT = 32_768


def populate(address, first_timestamp):
    """Create both one-partition topics. Use one fixed CreateTime in milliseconds."""
    from confluent_kafka import Producer, libversion
    from confluent_kafka.admin import AdminClient, NewTopic

    if libversion()[0] != "2.16.0":
        raise ValueError(f"unexpected librdkafka: {libversion()}")
    admin = AdminClient({"bootstrap.servers": address})
    for topic in BATCHES:
        request = admin.create_topics([NewTopic(topic, 1, 1)], request_timeout=15)
        request[topic].result(timeout=20)
    del admin

    receipts = {}
    for topic, size in BATCHES.items():
        producer = Producer({
            "bootstrap.servers": address, "acks": "all", "enable.idempotence": False,
            "max.in.flight.requests.per.connection": 1, "retries": 0,
            "compression.type": "none", "linger.ms": 5000, "message.timeout.ms": 20000,
            "batch.size": 1_048_576, "batch.num.messages": size,
        })
        seen = 0

        def delivered(error, message):
            nonlocal seen
            if (error or message.topic() != topic or message.partition() != 0
                    or message.offset() != seen or message.key() is not None
                    or message.value() != str(seen).encode("ascii")):
                raise ValueError(f"{topic} delivery mismatch at {seen}: {error}")
            seen += 1

        for start in range(0, COUNT, size):
            for offset in range(start, start + size):
                producer.produce(topic, partition=0, key=None, value=str(offset).encode("ascii"),
                                 timestamp=first_timestamp, on_delivery=delivered)
            if producer.flush(25) or seen != start + size:
                raise ValueError(f"{topic} incomplete batch at {start}: {seen} receipts")
        del producer
        receipts[topic] = {"records": seen, "first_offset": 0, "last_offset": seen - 1,
                           "timestamp_ms": first_timestamp, "records_per_batch": size}
    return receipts


def _table_entry(value):
    for _ in range(8):
        value = (value >> 1) ^ (0x82F63B78 if value & 1 else 0)
    return value


_TABLE = tuple(map(_table_entry, range(256)))


def _crc32c(data):
    value = 0xFFFFFFFF
    for byte in data:
        value = (value >> 8) ^ _TABLE[(value ^ byte) & 255]
    return value ^ 0xFFFFFFFF


def _journal(path, count):
    raw = path.read_bytes()
    if (raw[:20] != b"PLJRNL01" + bytes(12)
            or raw[20:24] != struct.pack(">I", _crc32c(raw[:20]))):
        raise ValueError(f"bad journal header in {path}")
    pos, offset = 24, 0
    while pos < len(raw):
        header = raw[pos:pos + 32]
        if (len(header) != 32 or header[:8] != b"PLENTRY1"
                or header[28:] != struct.pack(">I", _crc32c(header[:28]))):
            raise ValueError(f"bad entry header in {path} at {pos}")
        length, base, n, crc = struct.unpack_from(">IQII", header, 8)
        pos += 32
        payload = raw[pos:pos + length]
        if (base != offset or n != count or not length or len(payload) != length
                or _crc32c(payload) != crc):
            raise ValueError(f"bad entry in {path} at {offset}")
        yield payload
        pos += length
        offset += n


def _partitions(root):
    paths = {}
    for row in _journal(root / "catalog.journal", 1):
        magic, op, topic_id, partitions, length = struct.unpack_from(">8sI16sIH", row)
        name = row[34:].decode("ascii")
        if (magic != b"PLTCAT01" or op != 0x01000000 or partitions != 1
                or len(name) != length or name in paths):
            raise ValueError(f"unexpected catalog operation for {name}")
        paths[name] = root / "partitions" / f"{topic_id.hex()}-0.journal"
    if set(paths) != set(BATCHES) or len(set(paths.values())) != len(BATCHES):
        raise ValueError(f"unexpected RF1 topic layout: {paths}")
    return paths


def _expected_records(start, size):
    """Canonical Kafka v2 record bytes, null key, zero timestamp delta, no headers."""
    records = bytearray()
    for delta in range(size):
        value = str(start + delta).encode("ascii")
        raw = delta << 1
        encoded = bytearray()
        while raw >= 128:
            encoded.append((raw & 127) | 128)
            raw >>= 7
        encoded.append(raw)
        # attributes, timestamp, offset, null key, value length, value, header count
        records.extend(((5 + len(encoded) + len(value)) << 1, 0, 0))
        records.extend(encoded)
        records.extend((1, len(value) << 1))
        records.extend(value)
        records.append(0)
    return records


def verify_one(name, data, first_timestamp=None):
    """Inspect one stopped data directory. No network, Java or native reader needed."""
    root = Path(data)
    if name not in ("apache", "rf1"):
        raise ValueError(name)
    paths = _partitions(root) if name == "rf1" else {}
    result = {}
    for topic, size in BATCHES.items():
        if name == "rf1":
            entries = list(_journal(paths[topic], size))
            if any(len(e) < 61 or struct.unpack_from(">i", e, 8)[0] + 12 != len(e)
                   for e in entries):
                raise ValueError(f"{topic}: expected one Kafka batch per RF1 entry")
            raw = b"".join(entries)
        else:
            files = sorted((root / f"{topic}-0").glob("*.log"))
            if [f.name for f in files] != ["00000000000000000000.log"]:
                raise ValueError(f"{topic}: unexpected Kafka segment layout {files}")
            raw = files[0].read_bytes()
        pos = 0
        for start in range(0, COUNT, size):
            base, length, epoch, magic, crc = struct.unpack_from(">qiiBI", raw, pos)
            end = pos + 12 + length
            if (base != start or epoch != 0 or magic != 2 or length < 49 or end > len(raw)
                    or _crc32c(raw[pos + 21:end]) != crc):
                raise ValueError(f"{name}/{topic} batch framing or CRC at {start}")
            if first_timestamp is None:
                first_timestamp, = struct.unpack_from(">q", raw, pos + 27)
            expected = (0, size - 1, first_timestamp, first_timestamp, -1, -1, -1, size)
            if (struct.unpack_from(">hiqqqhii", raw, pos + 21) != expected
                    or raw[pos + 61:end] != _expected_records(start, size)):
                raise ValueError(f"{name}/{topic} header or records at {start}")
            pos = end
        if pos != len(raw):
            raise ValueError(f"{name}/{topic} trailing bytes: {len(raw) - pos}")
        result[topic] = {"records": COUNT, "records_per_batch": size, "batches": COUNT // size,
                         "timestamp_ms": first_timestamp, "bytes": len(raw),
                         "sha256": hashlib.sha256(raw).hexdigest()}
    return result


def verify(rf1_data, apache_data, first_timestamp=None):
    """Require identical complete assigned Kafka batches, including leader epoch and CRC."""
    result = {"rf1": verify_one("rf1", rf1_data, first_timestamp),
              "apache": verify_one("apache", apache_data, first_timestamp)}
    if result["rf1"] != result["apache"]:
        raise ValueError(f"broker histories differ: {result}")
    return result
