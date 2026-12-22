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


def binary_digest(binary):
    with binary.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def manifest(binary):
    spec = json.loads((ROOT / "provider.json").read_bytes())
    if spec["executable"] != NAME:
        raise ValueError("Unexpected executable name")
    spec.update(target=f"{SYSTEM}-{ARCH}", sha256=binary_digest(binary))
    return (json.dumps(spec, indent=2) + "\n").encode()


def stage(destination):
    rustc = subprocess.check_output(["rustc", "-vV"], cwd=ROOT, text=True)
    host = next(line.removeprefix("host: ") for line in rustc.splitlines() if line.startswith("host: "))
    os_field = "darwin" if SYSTEM == "macos" else SYSTEM
    if host.split("-")[0] != ARCH or os_field not in host.split("-"):
        raise ValueError("Native Rust host and packaging target differ")
    # An explicit target overrides Cargo config and CARGO_BUILD_TARGET.
    build = subprocess.run(["cargo", "build", "--locked", "--release", "--bin", NAME,
                            "--target", host, "--target-dir", "target", "--message-format=json"],
                           cwd=ROOT, check=True, stdout=subprocess.PIPE, text=True)
    artifacts = [row["executable"] for row in map(json.loads, build.stdout.splitlines())
                 if row.get("reason") == "compiler-artifact" and row["target"]["name"] == NAME
                 and row.get("executable")]
    if len(artifacts) != 1 or Path(artifacts[0]).name != BINARY:
        raise ValueError("Expected one native provider executable")
    destination.mkdir(parents=True, exist_ok=False)
    binary = destination / BINARY
    shutil.copy2(artifacts[0], binary)
    (destination / "provider.json").write_bytes(manifest(binary))


def verify(directory, public_key):
    data = directory / "provider.json"
    signature = directory / "provider.sig"
    spec = json.loads(data.read_bytes())
    if (spec.get("target") != f"{SYSTEM}-{ARCH}" or spec.get("executable") != NAME
            or spec.get("id") != "org.remakelive.kick" or spec.get("protocol") != 1
            or spec.get("schemaVersion") != 1 or spec.get("sha256") != binary_digest(directory / BINARY)
            or signature.stat().st_size != 64):
        raise ValueError("Manifest, target, binary or signature length mismatch")
    subprocess.run(["openssl", "pkeyutl", "-verify", "-pubin", "-inkey", public_key,
                    "-rawin", "-in", data, "-sigfile", signature], check=True)


def smoke(directory):
    # Sign a temporary copy only. The test key is never a release identity.
    with tempfile.TemporaryDirectory() as tmp:
        package = Path(tmp) / "fixture"
        shutil.copytree(directory, package)
        # Verification must not depend on the version in this checkout.
        data = package / "provider.json"
        spec = json.loads(data.read_bytes())
        spec["version"] = "0.0.0-smoke"
        data.write_text(json.dumps(spec), encoding="utf8")
        private = Path(tmp) / "test.pem"
        public = Path(tmp) / "test.pub"
        subprocess.run(["openssl", "genpkey", "-algorithm", "ED25519", "-out", private], check=True)
        subprocess.run(["openssl", "pkey", "-in", private, "-pubout", "-out", public], check=True)
        subprocess.run(["openssl", "pkeyutl", "-sign", "-inkey", private, "-rawin",
                        "-in", package / "provider.json", "-out", package / "provider.sig"], check=True)
        verify(package, public)
        signature = package / "provider.sig"
        valid = signature.read_bytes()
        signature.write_bytes(bytes([valid[0] ^ 1]) + valid[1:])
        try:
            verify(package, public)
        except subprocess.CalledProcessError:
            signature.write_bytes(valid)
        else:
            raise AssertionError("Changed signature passed verification")
        with (package / BINARY).open("ab") as binary:
            binary.write(b"changed")
        try:
            verify(package, public)
        except ValueError:
            print("Rejected both altered signature and altered executable")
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
