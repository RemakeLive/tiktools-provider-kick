"""Stage the native release for detached signing, or verify a signed directory."""
import argparse
import hashlib
import json
import platform
import shutil
import subprocess
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
NAME = "tiktools-provider-kick"
SYSTEM = {"Windows": "windows", "Linux": "linux", "Darwin": "macos"}[platform.system()]
ARCH = {"amd64": "x86_64", "x86_64": "x86_64", "arm64": "aarch64",
        "aarch64": "aarch64"}[platform.machine().lower()]
BINARY = NAME + (".exe" if SYSTEM == "windows" else "")


def manifest(binary):
    spec = json.loads((ROOT / "provider.json").read_bytes())
    if spec["executable"] != NAME:
        raise ValueError("Unexpected executable name")
    with binary.open("rb") as stream:
        spec.update(target=f"{SYSTEM}-{ARCH}", sha256=hashlib.file_digest(stream, "sha256").hexdigest())
    return (json.dumps(spec, indent=2) + "\n").encode()


def stage(destination):
    subprocess.run(["cargo", "build", "--locked", "--release", "--target-dir", "target"],
                   cwd=ROOT, check=True)
    destination.mkdir(parents=True, exist_ok=False)
    binary = destination / BINARY
    shutil.copy2(ROOT / "target" / "release" / BINARY, binary)
    (destination / "provider.json").write_bytes(manifest(binary))


def verify(directory, public_key):
    data = directory / "provider.json"
    signature = directory / "provider.sig"
    if data.read_bytes() != manifest(directory / BINARY) or signature.stat().st_size != 64:
        raise ValueError("Manifest, target, binary or signature length mismatch")
    subprocess.run(["openssl", "pkeyutl", "-verify", "-pubin", "-inkey", public_key,
                    "-rawin", "-in", data, "-sigfile", signature], check=True)


def smoke(directory):
    # Sign a temporary copy only. The test key is never a release identity.
    with tempfile.TemporaryDirectory() as tmp:
        package = Path(tmp) / "fixture"
        shutil.copytree(directory, package)
        private = Path(tmp) / "test.pem"
        public = Path(tmp) / "test.pub"
        subprocess.run(["openssl", "genpkey", "-algorithm", "ED25519", "-out", private], check=True)
        subprocess.run(["openssl", "pkey", "-in", private, "-pubout", "-out", public], check=True)
        subprocess.run(["openssl", "pkeyutl", "-sign", "-inkey", private, "-rawin",
                        "-in", package / "provider.json", "-out", package / "provider.sig"], check=True)
        verify(package, public)
        with (package / BINARY).open("ab") as binary:
            binary.write(b"changed")
        try:
            verify(package, public)
        except ValueError:
            return
        raise AssertionError("Changed executable passed verification")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("directory", type=Path)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--stage", action="store_true")
    mode.add_argument("--verify", type=Path, metavar="TRUSTED_PUBLIC_PEM")
    mode.add_argument("--smoke", action="store_true")
    args = parser.parse_args()
    if args.stage:
        stage(args.directory)
    elif args.verify:
        verify(args.directory, args.verify)
    else:
        smoke(args.directory)
