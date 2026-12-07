"""Require the packaged Rust client app to reject a deliberately damaged post-transfer marker."""

import argparse
import json
from pathlib import Path
import mixed


class TamperedProducer:
    base = mixed.Producer
    changed = []

    def __init__(self, config):
        self.source = self.base(config)

    def flush(self, *args):
        return self.source.flush(*args)

    def produce(self, *args, **kwargs):
        if kwargs["partition"] == 0 and kwargs["key"].startswith(b"returned/0/"):
            kwargs["value"] += b"!"
            self.changed.append(kwargs["key"].decode())
        return self.source.produce(*args, **kwargs)


p = argparse.ArgumentParser(description=__doc__)
for n in ("repo", "kafka", "rust", "driver", "output"):
    p.add_argument("--" + n, required=True, type=lambda s: Path(s).resolve())
a = p.parse_args()
a.group = "pl-return-negative"
a.first = "rust-first"
mixed.Producer = TamperedProducer
try:
    mixed.check(a)
except Exception as e:
    observations = json.loads((a.output / "observations.json").read_text())
    rust = (a.output / "rust.log").read_text().strip()
    assert observations["status"] == "failed" and len(TamperedProducer.changed) == 1
    assert "key or value differs after returning ownership" in rust, (rust, str(e))
    assert "final_commits" not in observations
    control = {
        "status": "correctly_rejected",
        "changed_key": TamperedProducer.changed[0],
        "appended_payload_byte": "21",
        "rust_error": rust,
        "harness_error": str(e),
    }
    (a.output / "control.json").write_text(json.dumps(control, indent=2) + "\n")
    print(control)
else:
    raise AssertionError("a corrupted return marker was accepted")
