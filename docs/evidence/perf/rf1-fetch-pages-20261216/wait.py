"""Fetch v6 long-poll and same-socket checks against private local listeners."""
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import socket
import sys
from time import monotonic_ns, sleep

ROOT = Path("docs/evidence/perf").resolve()
for study in ("rf1-discovery-20261216", "rf1-create-topics-20261216", "rf1-fetch-poll-20261216"):
    sys.path.insert(0, str(ROOT / study))

import poll
import probe
from verify import broker


def call(sock, wait):
    request = poll.request(6, {"empty": [0]}, wait=wait)
    start = monotonic_ns()
    sock.sendall(request)
    try:
        data = poll.receive(sock)
    except (ConnectionResetError, EOFError) as exc:
        return dict(wait=wait, ns=monotonic_ns() - start, error=type(exc).__name__)
    elapsed = monotonic_ns() - start
    key = poll.decode(data, 6, {"empty": [0]})["empty/0"]
    return dict(wait=wait, ns=elapsed, row=key, response=data.hex())


def check(label, address, wait):
    with socket.create_connection(("127.0.0.1", int(address.split(":")[1])), 75) as sock:
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        for _ in range(100):
            ready = call(sock, 0)
            if ready["row"] == [0, 0, -1, 0]:
                break
            assert ready["row"][0] in (3, 6)
            sleep(.05)
        else:
            raise TimeoutError(label)
        result = call(sock, wait)
        if "row" in result:
            assert result["response"] == ready["response"]
            follow = call(sock, 0)
            assert follow["response"] == ready["response"]
            result["follow_ns"] = follow["ns"]
        return result


def run(out, label, binary, waits):
    with broker(str(out / label), binary) as address:
        topics = [("empty", 1, 0)]
        assert probe.capture(address, probe.request(4, topics, False)) == probe.response(topics, None)
        with ThreadPoolExecutor(len(waits)) as pool:
            results = list(pool.map(lambda wait: check(label, address, wait), waits))
        (out / (label + ".json")).write_text(json.dumps(results, indent=2) + "\n")
        print(label, [(r["wait"], round(r["ns"] / 1e6, 2), r.get("error", "ok")) for r in results],
              flush=True)


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    dest = Path(sys.argv[1]).resolve()
    dest.mkdir()
    peers = [(name, None if val == "apache" else Path(val).resolve(strict=True))
             for name, val in (arg.split("=", 1) for arg in sys.argv[2:])]
    with ThreadPoolExecutor(len(peers)) as pool:
        tasks = [pool.submit(run, dest, name, binary, [150, 31000]) for name, binary in peers]
        for task in tasks:
            task.result()
