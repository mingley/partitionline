"""Compare two operator write paths on copies of the stopped four-partition seed."""

import argparse
import contextlib
import os
import shutil
from pathlib import Path

from compare import broker, free_ports, io_counts, save, wait_ready
from multipart import readback, values


def main():
    p = argparse.ArgumentParser(description=__doc__)
    for name in ("before", "after", "seed", "output"):
        p.add_argument(name, type=Path)
    p.add_argument("--broker-cpu", type=int, required=True)
    p.add_argument("--client-cpu", type=int, required=True)
    args = p.parse_args()
    out = args.output
    out.mkdir(parents=True, exist_ok=False)
    os.sched_setaffinity(0, {args.client_cpu})
    os.environ["TOKIO_WORKER_THREADS"] = "1"
    expected = values()
    rows = []
    with contextlib.ExitStack() as stack:
        peers = {}
        for name, port in zip(("before", "after"), free_ports()):
            data = out / name
            shutil.copytree(args.seed, data)
            address = f"127.0.0.1:{port}"
            proc = stack.enter_context(broker(getattr(args, name).resolve(), data, address,
                                              args.broker_cpu, out / (name + ".log")))
            wait_ready(address, proc)
            peers[name] = (proc, address)
        for i in range(-2, 24):
            order = ("after", "before") if i % 4 in (1, 2) else ("before", "after")
            for name in order:
                proc, address = peers[name]
                for page in ((65536, 1048576) if i % 2 == 0 else (1048576, 65536)):
                    before = io_counts(proc)
                    row = readback(address, page, expected)
                    after = io_counts(proc)
                    rows.append({"i": i, "peer": name, "page": page, **row,
                                 "write_calls": after["syscw"] - before["syscw"]})
            save(out / "trials.json", rows)


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("validation requires assertions")
    main()
