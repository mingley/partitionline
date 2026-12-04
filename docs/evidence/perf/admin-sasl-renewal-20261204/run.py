"""Run a frozen offset benchmark with a private test CA and disposable SASL credentials."""
import argparse
import os
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile

parser = argparse.ArgumentParser(description=__doc__)
for name in ("runner", "build", "kafka", "output"):
    parser.add_argument("--" + name, type=Path, required=True)
parser.add_argument("--rounds", type=int, default=101)
parser.add_argument("--warmups", type=int, default=4)
parser.add_argument("--phase", type=int, default=0)
parser.add_argument("--session-ms", type=int, default=3500)
parser.add_argument("--broker-cpu", type=int, default=3)
parser.add_argument("--remote-broker-cpu", type=int)
parser.add_argument("--client-cpu", type=int, default=4)
parser.add_argument("--verify-coordinator-move", action="store_true")
args = parser.parse_args()
out = args.output.resolve()
out.mkdir(parents=True, exist_ok=False)
with tempfile.TemporaryDirectory(prefix="partitionline-offset-tls-") as private:
    cert = Path(private)
    password = secrets.token_hex(18)
    store_password = secrets.token_hex(18)
    env = {
        **os.environ,
        "PL_STUDY_PASSWORD": password,
        "PL_STUDY_STORE": store_password,
        "PL_STUDY_TRUST": str(cert / "trust.p12"),
        "PL_STUDY_CA": str(cert / "ca.crt"),
        "PL_STUDY_KEYSTORE": str(cert / "server.p12"),
        "PL_STUDY_MAX_REAUTH": str(args.session_ms),
    }
    def generate(command):
        subprocess.run(command, cwd=cert, env=env, check=True,
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

    generate(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2",
              "-keyout", "ca.key", "-out", "ca.crt", "-subj", "/CN=Partitionline local fixture CA",
              "-addext", "basicConstraints=critical,CA:TRUE"])
    generate(["openssl", "req", "-newkey", "rsa:2048", "-nodes", "-keyout", "server.key",
              "-out", "server.csr", "-subj", "/CN=localhost"])
    (cert / "ext").write_text(
        "subjectAltName=DNS:localhost,IP:127.0.0.1\nbasicConstraints=CA:FALSE\n"
        "keyUsage=digitalSignature,keyEncipherment\nextendedKeyUsage=serverAuth\n"
    )
    generate(["openssl", "x509", "-req", "-in", "server.csr", "-CA", "ca.crt",
              "-CAkey", "ca.key", "-CAcreateserial", "-days", "2",
              "-out", "server.crt", "-extfile", "ext"])
    generate(["openssl", "pkcs12", "-export", "-in", "server.crt", "-inkey", "server.key",
              "-certfile", "ca.crt", "-out", "server.p12", "-name", "broker",
              "-passout", "env:PL_STUDY_STORE"])
    generate(["java", "-m", "java.base/sun.security.tools.keytool.Main", "-importcert",
              "-noprompt", "-alias", "fixture-ca", "-file", "ca.crt", "-keystore",
              "trust.p12", "-storetype", "PKCS12", "-storepass:env", "PL_STUDY_STORE"])
    command = [
        sys.executable, str(args.runner.resolve()), str(out / "run"), "--build",
        str(args.build.resolve()), "--kafka", str(args.kafka.resolve()), "--rounds",
        str(args.rounds), "--warmups", str(args.warmups), "--phase", str(args.phase),
        "--broker-cpu", str(args.broker_cpu), "--client-cpu", str(args.client_cpu),
    ]
    if args.remote_broker_cpu is not None:
        command.extend(["--remote-broker-cpu", str(args.remote_broker_cpu)])
    if args.verify_coordinator_move:
        command.append("--verify-coordinator-move")
    try:
        with (out / "live.log").open("w") as log:
            subprocess.run(command, env=env, check=True, stdout=log, stderr=subprocess.STDOUT)
    finally:
        for config in (out / "run").glob("*.properties"):
            clean = config.read_text().replace(password, "<fixture-password>")
            config.write_text(clean.replace(store_password, "<fixture-keystore-password>"))
