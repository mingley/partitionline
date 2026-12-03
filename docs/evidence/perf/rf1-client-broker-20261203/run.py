"""Run the three-cell RF1 diagnostic against two disposable local brokers."""
import argparse
import gzip
import hashlib
import json
import os
from pathlib import Path
import runpy
import subprocess
import uuid

from confluent_kafka.admin import AdminClient, NewTopic


def run(exe, args, env, output, *, check=True):
    with output.open("wb") as stdout, output.with_suffix(".stderr").open("wb") as stderr:
        return subprocess.run([exe, *args], env=env, stdout=stdout, stderr=stderr,
                              check=check, timeout=180).returncode


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("bin_dir", type=Path, help="bench- and fetch- executables for 0.2.0 and main")
    parser.add_argument("java_classpath", help="Kafka 4.3.1 libraries and compiled LatencyReadback")
    parser.add_argument("output", type=Path, help="new directory for raw outputs")
    parser.add_argument("--apache", required=True, help="Apache RF1 bootstrap address")
    parser.add_argument("--rf1", required=True, help="operator serve bootstrap address")
    args = parser.parse_args()
    args.output.mkdir()
    root = Path(__file__).resolve().parents[4]
    replay = runpy.run_path(root / "benchmarks/runtime/tools/open-loop-replay.py")["validate_open_loop"]
    rows = []
    prefix = uuid.uuid4().hex[:12]
    cells = [("0.2.0", "apache"), ("main", "apache"), ("main", "rf1")]
    rate = 1000
    warmup, count = 10000, 20000
    for rep in range(3):
        for version, broker in cells[rep:] + cells[:rep]:
            tag = f"{rep + 1}-{version}-{broker}"
            print(tag, flush=True)
            endpoint = getattr(args, broker)
            trial = args.output / tag
            trial.mkdir()
            topic = f"pl-{prefix}-{tag}"
            admin = AdminClient({"bootstrap.servers": endpoint})
            admin.create_topics([NewTopic(topic, 1, 1)], request_timeout=10)[topic].result(timeout=15)
            del admin
            env = dict(PATH=os.environ["PATH"], LANG="C", KAFKA_BOOTSTRAP=endpoint, KAFKA_TOPIC=topic,
                       ACKS="1", LINGER_MS="0", PAYLOAD_BYTES="100", WARMUP=str(warmup),
                       TOKIO_WORKER_THREADS="2")
            produce = trial / "produce.jsonl"
            run(args.bin_dir / f"bench-{version}", [], dict(env, COUNT=str(count),
                MODE="produce", LATENCY_MODE="open-loop", RATE_PER_SECOND=str(rate)), produce)
            raw = produce.read_bytes()
            records = [json.loads(line) for line in raw.splitlines()]
            summary = records.pop()
            replay(records, summary, rate)
            if summary["outcomes"]["acknowledged"] != count:
                raise RuntimeError(f"{tag}: incomplete Produce acknowledgments")
            produce.with_suffix(".jsonl.gz").write_bytes(gzip.compress(raw, compresslevel=2, mtime=0))
            produce.unlink()
            fetch = trial / "fetch.json"
            fetch_rc = run(args.bin_dir / f"fetch-{version}", [], dict(env, COUNT=str(warmup + count),
                FETCH_MODE="manual", VERIFY="0", ISOLATION="read_uncommitted", MIN_BYTES="1",
                MAX_WAIT_MS="100", MAX_BYTES="65536", MAX_PARTITION_BYTES="65536",
                RUN_TIMEOUT_MS="30000"), fetch, check=False)
            read = json.loads(fetch.read_text())
            if fetch_rc == 0 and (read["consumed"], read["measured_records"], read["measured_value_bytes"]) != (
                    count + warmup, count, count * 100):
                raise RuntimeError(f"{tag}: Fetch count or bytes differ")
            audit = trial / "readback.json"
            run("java", ["-cp", args.java_classpath, "LatencyReadback", endpoint, topic,
                         str(count + warmup)], env, audit)
            verified = json.loads(audit.read_text())
            if verified["status"] != "pass" or verified["verified"] != count + warmup:
                raise RuntimeError(f"{tag}: Java readback differs")
            rows.append(dict(trial=tag, raw_sha256=hashlib.sha256(raw).hexdigest(),
                             acknowledged=count, java_verified=verified["verified"],
                             end_to_end_us={p: summary["end_to_end"][p] for p in
                                            ("p50_us", "p95_us", "p99_us", "p99_9_us")},
                             elapsed_ns=summary["elapsed_ns"], fetch_exit=fetch_rc, fetch_count=read["consumed"],
                             fetch_rec_s=read["consumed_rec_s"] if fetch_rc == 0 else None))
            (args.output / "trials.json").write_text(json.dumps(rows, indent=2) + "\n")

    if any(row["fetch_exit"] != 0 for row in rows):
        raise SystemExit("one or more Fetch trials failed; see trials.json")


if __name__ == "__main__":
    main()
