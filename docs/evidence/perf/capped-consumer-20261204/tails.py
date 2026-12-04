"""Repeat capped consumer tail measurements on both stopped study histories."""
import argparse
import contextlib
import gzip
import json
from pathlib import Path

from wire import serve_copies, study


def run(args):
    with serve_copies(args) as (addresses, brokers), contextlib.ExitStack() as stack:
        readers = {}
        for peer, address in addresses.items():
            for name in ("before", "candidate"):
                reader = study["Reader"](
                    ["taskset", "-c", str(args.client_cpu), (args.build / "bin" / name).resolve(), address],
                    args.output / f"{peer}-{name}.log")
                readers[peer, name] = reader
                stack.callback(reader.log.close)
                stack.callback(reader.stop, False)
        cases = study["CASES"]
        with (args.output / "tails.jsonl.gz").open("xb") as data, gzip.GzipFile(
                filename="", fileobj=data, mode="wb", mtime=0) as out:
            for repeat in range(-10, 200):
                for slot in range(len(cases)):
                    case = (repeat + slot) % len(cases)
                    batch, page = cases[case]
                    clients = ("before", "candidate") if (repeat + case) % 2 == 0 else ("candidate", "before")
                    for order, name in enumerate(clients):
                        peers = ("apache", "rf1") if (repeat + case + (name == "before")) % 4 < 2 else ("rf1", "apache")
                        for server_order, peer in enumerate(peers):
                            row = study["scan"](readers[peer, name], brokers[peer].pid, f"scan-b{batch}", page)
                            row.update(repeat=repeat, order=order, server_order=server_order,
                                       server=peer, client=name, batch=batch, page=page)
                            out.write((json.dumps(row, separators=(",", ":")) + "\n").encode())
                if (repeat + 1) % 50 == 0:
                    print(f"completed tail round {repeat + 1}", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ("kafka", "operator", "results", "build", "output"):
        parser.add_argument(arg, type=Path)
    parser.add_argument("--broker-cpu", required=True, type=int)
    parser.add_argument("--client-cpu", required=True, type=int)
    args = parser.parse_args()
    if not __debug__ or args.broker_cpu == args.client_cpu:
        parser.error("enable assertions and use separate CPUs")
    run(args)
