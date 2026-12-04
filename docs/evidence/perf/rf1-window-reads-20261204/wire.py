"""Replay byte-verified Fetch v6 calls against a private stopped RF1 store, optionally under strace."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import runpy
import shutil
import signal
import socket
import struct
import subprocess
import tempfile
import time


def sha(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def run(args):
    if not __debug__ or args.rounds < 1 or args.client_cpu == args.broker_cpu:
        raise ValueError(
            "enable assertions, choose two distinct CPUs and a positive round count"
        )
    fixture = args.fixtures.resolve()
    scan = runpy.run_path(str(fixture / "fetch_v6.py"))["scan"]
    args.output.mkdir(parents=True, exist_ok=False)
    topics = [f"fresh-rf1-{i}" for i in range(6)]
    identity = json.loads(args.identity.read_text())
    assert {args.client_cpu, args.broker_cpu} <= os.sched_getaffinity(0)
    os.sched_setaffinity(0, {args.client_cpu})
    work = args.output.resolve()
    rows = []
    with tempfile.TemporaryDirectory(dir=work) as temp:
        data = Path(temp) / "data"
        shutil.copytree(args.fresh / "candidate-data", data)
        with socket.socket() as reserve:
            reserve.bind(("127.0.0.1", 0))
            port = reserve.getsockname()[1]
        address = f"127.0.0.1:{port}"
        command = [
            "taskset",
            "-c",
            str(args.broker_cpu),
            str(args.operator.resolve()),
            "serve",
            "--data",
            str(data),
            "--listen",
            address,
            "--advertise-host",
            "127.0.0.1",
            "--cluster",
            "scan-study",
        ]
        if args.sampler:
            if args.trace:
                raise ValueError("measure tracing and socket sampling in separate runs")
            command[3:3] = [
                "env",
                "LD_PRELOAD=" + str(args.sampler.resolve()),
                "PL_FETCH_SAMPLE_FILE=" + str(work / "socket-samples.bin"),
            ]
        if args.trace:
            command = [
                "strace",
                "-ff",
                "-qq",
                "--absolute-timestamps=unix,ns",
                "--syscall-times=ns",
                "--decode-fds=socket",
                "-s",
                "0",
                "-o",
                str(work / "syscalls"),
                "-e",
                "trace=read,pread64,lseek,fstat,statx,recvfrom,sendto,recvmsg,sendmsg,readv,writev",
                *command,
            ]
        with (work / "operator.log").open("w") as log:
            proc = subprocess.Popen(
                command,
                stdout=log,
                stderr=log,
                start_new_session=True,
                env={**os.environ, "TOKIO_WORKER_THREADS": "1", "LC_ALL": "C"},
            )
            try:
                for _ in range(400):
                    if proc.poll() is not None:
                        raise RuntimeError(log.name)
                    try:
                        with socket.create_connection(("127.0.0.1", port), timeout=0.1):
                            break
                    except OSError:
                        time.sleep(0.025)
                else:
                    raise RuntimeError("private listener did not start")
                for repeat in range(-2, args.rounds):
                    for slot in range(len(topics)):
                        topic = topics[(slot + repeat + args.phase) % len(topics)]
                        mono_begin = time.monotonic_ns()
                        begin = time.time_ns()
                        result = scan(address, topic, 4500, 1048576)
                        end = time.time_ns()
                        mono_end = time.monotonic_ns()
                        assert (
                            result["batch_sha256"] == identity["batches"]["rf1"][topic]
                        )
                        assert (
                            len(result["fetch_ns"]) == 1
                            and result["partial_bytes"] == 0
                        )
                        framing = (
                            4 + 12 + 2 + len(topic) + struct.calcsize(">iihqqqi") + 4
                        )
                        rows.append(
                            dict(
                                phase=args.phase,
                                repeat=repeat,
                                topic=topic,
                                start_unix_ns=begin,
                                first_mono_ns=mono_begin,
                                last_mono_ns=mono_end,
                                end_unix_ns=end,
                                wire_response_bytes=framing + result["record_bytes"],
                                **result,
                            )
                        )
            finally:
                if proc.poll() is None:
                    os.killpg(proc.pid, signal.SIGTERM)
                    try:
                        proc.wait(timeout=10)
                    except subprocess.TimeoutExpired:
                        os.killpg(proc.pid, signal.SIGKILL)
                        proc.wait()
    (work / "observations.json").write_text(
        json.dumps(
            dict(
                port=port,
                trace=args.trace,
                sampler=sha(args.sampler) if args.sampler else None,
                rows=rows,
                client_cpu=args.client_cpu,
                broker_cpu=args.broker_cpu,
                operator_sha256=sha(args.operator),
                fresh_trials_sha256=sha(args.fresh / "fresh-trials.json"),
            ),
            indent=2,
        )
        + "\n"
    )


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    for name in ("fresh", "fixtures", "identity", "operator", "output"):
        p.add_argument("--" + name, type=Path, required=True)
    for name in ("client-cpu", "broker-cpu", "phase", "rounds"):
        p.add_argument("--" + name, type=int, required=True)
    p.add_argument("--trace", action="store_true")
    p.add_argument("--sampler", type=Path)
    run(p.parse_args())
