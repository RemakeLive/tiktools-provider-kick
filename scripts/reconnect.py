"""Read only protocol lifecycle metadata for a consenting public channel."""
import argparse
import json
from pathlib import Path
import re
import subprocess
import threading

ROOT = Path(__file__).resolve().parents[1]


def frame(stream):
    header = stream.read(4)
    size = int.from_bytes(header, "big")
    if len(header) != 4 or not 0 < size <= 4 * 1024 * 1024:
        raise RuntimeError("Missing or invalid protocol frame")
    return json.loads(stream.read(size))


def check(child, channel):
    hello = frame(child.stdout)
    if hello != {"kind": "hello", "protocol": 1, "id": "org.remakelive.kick"}:
        raise RuntimeError("Unexpected handshake")
    data = json.dumps(dict(command="subscribe", stream="pilot", channel=channel)).encode()
    child.stdin.write(len(data).to_bytes(4, "big") + data)
    child.stdin.flush()
    expected = iter(("session_start", "reconnecting", "connected"))
    while True:
        batch = frame(child.stdout)
        if batch["kind"] == "failure":
            raise RuntimeError("Guest access failed")
        for item in batch["batch"]["messages"]:
            kind = item["kind"]
            if item["stream"] != "pilot":
                raise RuntimeError("Unexpected stream")
            if kind in ("event", "gap"):
                continue
            state = item.get("state", kind)
            if state != next(expected):
                raise RuntimeError("Unexpected session transition")
            if state == "session_start" and not item["channel"]["roomId"]:
                raise RuntimeError("Missing room ID")
            if state == "connected":
                child.stdin.close()
                if child.wait(timeout=4) != 0:
                    raise RuntimeError("Host EOF shutdown failed")
                return


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--consenting-channel", required=True)
    channel = parser.parse_args().consenting_channel
    if not re.fullmatch(r"[a-zA-Z0-9_-]{1,64}", channel):
        parser.error("Provide the bare channel login")
    build = subprocess.check_output(
        ["cargo", "build", "--locked", "--example", "reconnect", "--message-format=json-render-diagnostics"],
        cwd=ROOT,
    )
    exe, = (row["executable"] for row in map(json.loads, build.splitlines())
            if row.get("reason") == "compiler-artifact" and row.get("executable")
            and row["target"]["name"] == "reconnect" and "example" in row["target"]["kind"])
    with subprocess.Popen([exe], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                          stderr=subprocess.DEVNULL) as child:
        deadline = threading.Timer(30, child.kill)
        deadline.start()
        try:
            check(child, channel)
        finally:
            deadline.cancel()
            if child.poll() is None:
                child.kill()
    print("Guest acknowledgement, forced disconnect, same-room reconnect and EOF passed")


if __name__ == "__main__":
    main()
