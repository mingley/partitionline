"""Revisit the short-records polls and check the recorded long-poll wire replies offline."""
import gzip
import json
from pathlib import Path
import statistics
import tarfile

HERE = Path(__file__).resolve().parent


def saved_waits():
    reply = None
    for label in ("before", "apache", "after"):
        results = json.loads((HERE / f"{label}.json").read_text())
        assert [r["wait"] for r in results] == [150, 31000]
        for r in results:
            if label == "before" and r["wait"] == 31000:
                assert r["error"] == "EOFError" and "follow_ns" not in r
            else:
                assert r["row"] == [0, 0, -1, 0] and r["follow_ns"] > 0
                reply = reply or r["response"]
                assert reply == r["response"]
            print(label, r["wait"], f"{r['ns']/1e6:.2f} ms", r.get("error", "reply and reuse"))


def poll_totals():
    # Zero-based polls containing the first complete offset in each v6 page.
    by_broker = {"rf1": {}, "apache": {}}
    with tarfile.open(HERE.parent / "short-records-20261216/raw.tar.gz") as archive:
        for phase in (0, 1):
            member = archive.extractfile(f"read_committed-{phase}/scans.jsonl.gz")
            with gzip.open(member, "rt") as src:
                for line in src:
                    r = json.loads(line)
                    if (r["client"], r["topic"], r["cap"]) != ("librdkafka", "catchup-b1", 256):
                        continue
                    if r["repeat"] < 0:
                        continue
                    key, result = (phase, r["repeat"]), r["result"]
                    samples = by_broker[r["broker"]]
                    assert r["phase"] == phase and key not in samples
                    assert result["outcome"] == "verified" and result["records"] == 49152
                    assert result["poll_records"] == [256] * 192 == [256] * len(result["poll_ns"])
                    times = result["poll_ns"]
                    first = sum(times[n] for n in (0, 56, 112, 168))
                    samples[key] = first, sum(times) - first, result["scan_ns"], result["lifecycle_ns"]
    print("Median ms  four polls  other 188  scan  lifecycle")
    for name, samples in by_broker.items():
        assert set(samples) == {(i, j) for i in (0, 1) for j in range(12)}
        print(name, *(f"{statistics.median(col)/1e6:.3f}" for col in zip(*samples.values())))
    print("RF1 faster scans", sum(row[2] < by_broker["apache"][k][2]
                                  for k, row in by_broker["rf1"].items()), "of 24")


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    saved_waits()
    poll_totals()
