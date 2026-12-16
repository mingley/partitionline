"""Run the public Rust commit/abort/commit history against fresh Kafka and verify from Java."""
import hashlib
import os
from pathlib import Path
import subprocess
import sys

from verify import broker, CLIENTS, JAVA

repo, client = (Path(s).resolve() for s in sys.argv[1:])
source = Path(__file__).resolve().with_name("ReadHistory.java")
assert hashlib.sha256(CLIENTS.read_bytes()).hexdigest() == "9e4514622675f9b24c83373d0d5b35dd7a4dba34bad69762fe90a9e54cfb71de"
subprocess.run(["java", "com.sun.tools.javac.Main", "-cp", CLIENTS, "-Xlint:all", "-Werror",
                "-d", ".", source], check=True, timeout=25)
with broker("txn-apache") as address:
    for feature, flags in (("default", []), ("all", ["--all-features"])):
        topic = "close-history-" + feature
        subprocess.run([client, "create", address, topic], timeout=40, check=True)
        env = dict(os.environ, PL_INIT_V6_BOOTSTRAP=address, PL_INIT_V6_TOPIC=topic)
        subprocess.run(["cargo", "test", "--offline", "--locked", *flags, "--test", "init_producer_id_v6",
                        "--", "--ignored", "--exact", "native_ordinary_transaction_history"],
                       cwd=repo, env=env, check=True, timeout=120, stdout=sys.stderr)
        subprocess.run(JAVA + ["ReadHistory", address, topic], check=True, timeout=50)
