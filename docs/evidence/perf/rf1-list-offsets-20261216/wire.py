"""Replay the published client, current client and Java wire cases, or check saved output."""
import csv
import hashlib
from pathlib import Path
import subprocess
import sys

HERE = Path(__file__).resolve().parent
TOPIC = "offset-probe"
PEERS = ["before", "default", "kafka", "apache"]
OLD_ERROR = 'Error: Broker { code: 42, message: "offset-probe-0" }'
SHAPES = ("earliest", "latest", "same", "bounds", "fragments", "overlap", "empty-fragment",
          "unsupported", "duplicate-over-unsupported", "duplicate-over-missing", "separate-topics",
          "split-missing", "many-fragments", "many-rows")


def check(directory):
    def read(name, delim):
        with (directory / name).open() as f:
            return list(csv.reader(f, delimiter=delim))[1:]

    subjects = []
    results = {}
    for label in PEERS:
        legacy = label in ("before", "default")
        subjects.append([label, "[0, 6, 0]", "[0, 6]" if legacy else OLD_ERROR])
        receipts = read(label + ".csv", ",")
        assert sorted((int(t), int(i)) for t, i, *_ in receipts) == [
            (t, i) for t in range(2) for i in range(3)]
        assert sorted(int(r[2]) for r in receipts) == list(range(6))
        for t, _, offset, *_ in receipts:
            assert int(offset) // 3 == int(t)
        rows = read(label + ".tsv", "\t")
        results[label] = rows
        expected = [(str(v), iso, case) for v in (1, 2, 3)
                    for iso in ["read_uncommitted", "read_committed"][:min(v, 2)]
                    for case in SHAPES]
        assert [(r[0], r[1], r[3]) for r in rows] == expected
        for i, row in enumerate(rows, 1):
            _, _, seq, case, query, want, got, throttle, status = row
            assert int(seq) == i and query and want and got and int(throttle) == 0
            match = not legacy or case in ("earliest", "latest", "separate-topics")
            assert (want == got) == match == (status == "PASS")
            assert status in ("PASS", "FAIL")
        print(label, sum(r[-1] == "PASS" for r in rows), "of", len(rows), "match")
    assert read("rust.tsv", "\t") == subjects
    assert results["before"] == results["default"]
    assert results["kafka"] == results["apache"]
    for old, new in zip(results["before"], results["apache"]):
        assert old[:6] == new[:6]


def run(client, old_client, before, after, strict):
    from verify import broker, JAVA, CLIENTS

    assert hashlib.sha256(CLIENTS.read_bytes()).hexdigest() == (
        "9e4514622675f9b24c83373d0d5b35dd7a4dba34bad69762fe90a9e54cfb71de")
    subprocess.run(["java", "com.sun.tools.javac.Main", "-cp", CLIENTS, "-Xlint:all", "-Werror",
                    "-d", ".", HERE / "ListOffsetsProbe.java"], check=True, timeout=30)
    targets = [Path(p).resolve() for p in (before, after, strict)] + [None]
    with open("rust.tsv", "w") as rust:
        print("peer", "split", "published_0.2.0", sep="\t", file=rust)
        for label, target in zip(PEERS, targets):
            legacy = label in ("before", "default")
            with broker(label, target) as addr:
                subprocess.run([client, "create", addr, TOPIC], check=True, timeout=40)
                with open(label + ".csv", "w") as out:
                    subprocess.run([client, "write", addr, TOPIC, "3", "2"],
                                   stdout=out, check=True, timeout=40)
                split = subprocess.check_output([client, "offsets", addr, TOPIC, "6"],
                                                text=True, timeout=40)
                old = subprocess.run([old_client, addr, TOPIC], timeout=40, capture_output=True,
                                     text=True)
                assert old.returncode == (0 if legacy else 1)
                print(label, split.strip(), (old.stdout + old.stderr).strip(), sep="\t", file=rust)
                with open(label + ".tsv", "w") as out:
                    result = subprocess.run(JAVA + ["ListOffsetsProbe", addr, TOPIC, "6"],
                                            timeout=45, stdout=out, stderr=subprocess.PIPE, text=True)
                if legacy:
                    assert result.returncode == 1 and "55 of 70 cases failed" in result.stderr
                else:
                    result.check_returncode()
    check(Path.cwd())


if __name__ == "__main__":
    if len(sys.argv) == 1:
        check(HERE / "wire")
    else:
        run(*sys.argv[1:])
