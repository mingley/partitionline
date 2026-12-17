"""Inspect only the delay selected by the proxy in the two restart tests."""
import json
from pathlib import Path
import sys

BASE = "c37018d1db3007f41c0d2872eb067b145728d845"
CHANGE = "6489d59f8e73fdedf2b58de9e7e916d46ab40ad2"


def extract(root):
    revisions = set()
    for owner in root.glob("*/owner.jsonl"):
        with owner.open() as stream:
            revisions.add(json.loads(next(stream))["source_sha"])
    revision, = revisions
    for nodes in (3, 5):
        wire, = root.glob(f"partitionline76-tcp-{nodes}-genesis-{nodes}-*/wire")
        events = [json.loads(p.read_text()) for p in wire.glob("*.forward.json")]
        delayed, = (r for r in events if r["selected_delay_ms"])
        request, = (r for r in events if not r["reply"] and all(
            r[k] == delayed[k] for k in ("connection", "rpc", "source", "target")
        ))
        yield dict(revision=revision, nodes=nodes, selected=delayed,
                   dropped=sum(r["disposition"] == "partition-drop" for r in events),
                   request=(wire / request["packet_file"]).read_bytes().hex(),
                   reply=(wire / delayed["packet_file"]).read_bytes().hex())


def number(b):
    return int.from_bytes(b, "big")


def check(row, require_data):
    d = row["selected"]
    assert d["selected_delay_ms"] == 800 and d["reply"] and d["kind"] == 21
    assert row["dropped"] > 0 and d["source"] != d["target"]
    if d["forward_started_ms"] is not None:
        assert d["forward_started_ms"] >= d["received_ms"] + 800
    request, reply = (bytes.fromhex(row[k]) for k in ("request", "reply"))
    for packet, kind in ((request, 20), (reply, 21)):
        assert len(packet) == 4 + number(packet[:4])
        assert packet[4:12] == b"PLPEER01" and packet[14] == kind
        assert number(packet[16:24]) == d["rpc"]
        crc = 0xffffffff
        for byte in packet[4:-4]:
            crc ^= byte
            for _ in range(8):
                crc = (crc >> 1) ^ (0x82f63b78 if crc & 1 else 0)
        assert crc ^ 0xffffffff == number(packet[-4:])
    assert len(reply) == 136 and reply[100] == 1
    count = number(request[124:128])
    if count == 0:
        assert not require_data and len(request) == 136
        assert request[100:116] == reply[108:124]
    else:
        assert count == 1 and request[148] == 0
        assert number(request[152:156]) == len(request) - 160
        assert request[156:-4] == b"reordered-late-ack"
        assert request[132:148] == reply[108:124]
        assert request[132:140] == reply[92:100]
    print(row["revision"][:8], row["nodes"], "voters, entries", count,
          "matched", number(reply[108:116]), number(reply[116:124]), d["disposition"])


if not __debug__ or len(sys.argv) > 2:
    raise SystemExit("Use python3 check.py [capture-directory] with assertions enabled")
if len(sys.argv) == 2:
    for sample in extract(Path(sys.argv[1])):
        check(sample, True)
else:
    samples = [json.loads(line) for line in Path(__file__).with_name("pairs.jsonl").read_text().splitlines()]
    assert [(s["revision"], s["nodes"]) for s in samples] == [
        (sha, n) for sha in (BASE, CHANGE) for n in (3, 5)
    ]
    for sample in samples:
        check(sample, sample["revision"] == CHANGE)
