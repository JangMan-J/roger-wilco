"""Materialize two immutable upstream inputs, independently of the bridge build."""

import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tarfile
import tempfile
import urllib.request


HERE = Path(__file__).resolve().parent
CACHE = HERE.parents[2] / "target" / "acp-v2"
REV = "4c9d154b65e8b47947892e825d7b4e1c8ffaad1b"
PINS = {
    "SDK": (
        "https://github.com/agentclientprotocol/rust-sdk/archive/refs/tags/v5.10.0.tar.gz",
        "e8c8b325004b5ac8023a2b02d63c7b7cee23eaa308e0b480a2a7b0b24c5c63ca",
    ),
    "SCHEMA": (
        f"https://raw.githubusercontent.com/agentclientprotocol/agent-client-protocol/{REV}/schema/v2/schema.unstable.json",
        "c5413de6ed7d7542a465e4c150eb76dbfbb7d50efe3b9f836b2984e5e86c0b4a",
    ),
}


def source(name):
    url, digest = PINS[name]
    local = os.getenv(f"ACP_V2_{name}")
    path = Path(local) if local else CACHE / digest
    if local or path.exists():
        data = path.read_bytes()
    else:
        with urllib.request.urlopen(url, timeout=60) as stream:
            data = stream.read()
    if hashlib.sha256(data).hexdigest() != digest:
        raise SystemExit(f"{name}: SHA-256 mismatch; refusing to change the reference")
    if not path.exists():
        path.write_bytes(data)
    return path


def prepare():
    CACHE.mkdir(parents=True, exist_ok=True)
    schema = json.loads(source("SCHEMA").read_bytes())
    archive = source("SDK")
    probe = (HERE / "probe.rs").read_bytes()
    key = hashlib.sha256(probe + PINS["SDK"][1].encode()).hexdigest()
    binary = CACHE / key
    if not binary.exists():
        # Build against the actual SDK workspace and its Cargo.lock. Neither
        # Roger's linked SDK nor a globally installed binary participates.
        with tempfile.TemporaryDirectory(dir=CACHE) as work:
            with tarfile.open(archive) as tar:
                tar.extractall(work, filter="data")
            root = Path(work) / "rust-sdk-5.10.0"
            src = root / "src/agent-client-protocol/src/bin"
            src.mkdir(exist_ok=True)
            (src / "probe.rs").write_bytes(probe)
            subprocess.run([
                "cargo", "build", "--locked", "-p", "agent-client-protocol",
                "--features", "unstable_protocol_v2,unstable,schemars",
                "--bin", "probe", "--target-dir", str(CACHE / "build"),
            ], check=True, cwd=root)
            shutil.copy(CACHE / "build/debug/probe", Path(work) / "probe")
            (Path(work) / "probe").replace(binary)
    return schema, binary
