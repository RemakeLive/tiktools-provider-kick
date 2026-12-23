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
    started = False
    attempt = 0
    while True:
        batch = frame(child.stdout)
        if batch["kind"] == "failure":
            raise RuntimeError("Guest access failed")
        for item in batch["batch"]["messages"]:
            kind = item["kind"]
            if item["stream"] != "pilot":
                raise RuntimeError("Unexpected stream")
            if not started:
                if kind != "session_start" or item["channel"]["id"] != channel:
                    raise RuntimeError("Unexpected subscription identity")
                if not re.fullmatch(r"[1-9][0-9]*", item["channel"]["roomId"]):
                    raise RuntimeError("Missing room ID")
                started = True
                continue
            if kind in ("event", "gap") and not attempt:
                continue
            if kind != "session_state":
                raise RuntimeError("Unexpected session transition")
            state = item["state"]
            if state == "reconnecting" and attempt < 3:
                attempt += 1
                if item["reconnectAttempt"] != attempt or item["retryAfterMs"] != 1000 << (attempt - 1):
                    raise RuntimeError("Unexpected retry order or delay")
                continue
            if state == "connected" and attempt and item["reconnectAttempt"] == attempt:
                child.stdin.close()
                if child.wait(timeout=4) != 0:
                    raise RuntimeError("Host EOF shutdown failed")
                return
            raise RuntimeError("Unexpected reconnect state")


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
