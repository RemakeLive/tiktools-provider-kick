"""Exercise a disposable, test-signed offline adapter through a real TikTools host."""
import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time
import uuid

from package import BINARY, ROOT, manifest

KICK = "org.remakelive.kick"
TWITCH = "org.remakelive.twitch"


def fixture():
    info = subprocess.check_output(["rustc", "-vV"], cwd=ROOT, text=True)
    host = next(line.removeprefix("host: ") for line in info.splitlines() if line.startswith("host: "))
    result = subprocess.check_output(["cargo", "test", "--locked", "--no-run", "--test",
                                      "protocol", "--target", host, "--message-format=json"], cwd=ROOT)
    paths = [row["executable"] for row in map(json.loads, result.splitlines())
             if row.get("executable") and row["target"]["name"] == "protocol"]
    path, = paths
    return path


def stage_desktop(portable, home, env):
    """Create a disposable release layout without modifying the original package."""
    if sys.platform != "linux" or not os.environ.get("DISPLAY"):
        raise RuntimeError("Desktop smoke requires Linux with an isolated X11 display")
    app = home / "app"
    app.mkdir()
    for name in ("tiktools-desktop", "tiktools-toolchain"):
        shutil.copy2(portable / name, app / name)
    shutil.copytree(portable / "web", app / "web")
    shutil.copytree(portable / "providers" / TWITCH, app / "providers" / TWITCH)
    (app / "plugins").mkdir()
    (home / "runtime").mkdir(mode=0o700)
    for key in ("DISPLAY", "XAUTHORITY", "DBUS_SESSION_BUS_ADDRESS", "LANG"):
        if key in os.environ:
            env[key] = os.environ[key]
    env.update(GIO_USE_VFS="local", GDK_BACKEND="x11", XDG_RUNTIME_DIR=str(home / "runtime"),
               LIBGL_ALWAYS_SOFTWARE="1", WEBKIT_DISABLE_DMABUF_RENDERER="1",
               TIKTOOLS_BUNDLED_PROVIDERS_DIR=str(app / "providers"))
    return [app / "tiktools-desktop"]


def run(cli, home, desktop):
    env = {k: os.environ[k] for k in ("PATH", "SystemRoot", "WINDIR") if k in os.environ}
    env.update(HOME=str(home), USERPROFILE=str(home), TIKTOOLS_HOME=str(home),
               TIKTOOLS_DATA_DIR=str(home / "data"), TIKTOOLS_CLOUD_ORIGIN="",
               TIKTOOLS_IPC_NAME=f"kick-{uuid.uuid4().hex}",
               TIKTOOLS_BUNDLED_PROVIDERS_DIR=str(home / "bundled"),
               TIKTOOLS_BUILTIN_PLUGINS_DIR=str(home / "builtin"),
               TIKTOOLS_DEV_PLUGINS_DIR=str(home / "development"),
               APPDATA=str(home / "config"), LOCALAPPDATA=str(home / "local"))
    command = stage_desktop(desktop, home, env) if desktop else [cli, "host", "--ipc"]
    package = home / "fixture"
    package.mkdir()
    binary = package / BINARY
    adapter = fixture()
    shutil.copy2(adapter, binary)
    key = home / "test.pem"
    subprocess.run(["openssl", "genpkey", "-algorithm", "ED25519", "-out", key], check=True)
    der = subprocess.check_output(["openssl", "pkey", "-in", key, "-pubout", "-outform", "DER"])
    trust = home / "data/providers/trusted-keys"
    trust.mkdir(parents=True)
    (trust / "pilot.pub").write_bytes(der[-32:])

    def sign(version):
        data = package / "provider.json"
        data.write_bytes(json.dumps(dict(json.loads(manifest(binary)), version=version)).encode())
        subprocess.run(["openssl", "pkeyutl", "-sign", "-inkey", key, "-rawin",
                        "-in", data, "-out", package / "provider.sig"], check=True)

    def call(*args, reject=False):
        result = subprocess.run([cli, "--json", *args], env=env, capture_output=True, timeout=10)
        if reject:
            if not result.returncode:
                raise RuntimeError("Unexpected acceptance")
            return
        if result.returncode:
            raise RuntimeError(result.stderr or result.stdout)
        return json.loads(result.stdout)

    def manage(*args, **kwargs):
        return call("--standalone", "provider", *args, **kwargs)

    sign("0.1.0")
    install = ("install", package, "pilot", "--first-rollback", "none")
    with binary.open("ab") as stream:
        stream.write(b"corruption")
    manage(*install, reject=True)
    shutil.copy2(adapter, binary)
    manage(*install)
    sign("0.1.1")
    manage("update", package, "pilot")
    if manage("rollback", KICK)["manifest"]["version"] != "0.1.0":
        raise RuntimeError("Rollback failed")

    def start():
        # A stale first-launch marker must not count as a successful restart.
        if desktop:
            (home / "logs/tiktools.log").unlink(missing_ok=True)
        return subprocess.Popen(command, env=env, cwd=home, stdout=subprocess.DEVNULL)

    def check_inventory(installed):
        entries = call("api", "call", "live.provider.list", "{}")
        expected = {TWITCH: "bundled"} if desktop else {}
        if installed:
            expected[KICK] = "installed"
        if {entry["id"]: entry["source"] for entry in entries} != expected:
            raise RuntimeError("Unexpected provider inventory in the running host")
        if any(not entry["enabled"] for entry in entries):
            raise RuntimeError("Expected active providers")

    def check_points():
        viewer, = call("points", "leaderboard")["viewers"]
        if (viewer["uniqueId"], viewer["totalChats"], viewer["points"]) != (
                "provider:org.remakelive.kick:3:123", 3, 3):
            raise RuntimeError("Expected three distinct chats and one suppressed replay")

    host = start()
    try:
        def wait(predicate):
            deadline = time.monotonic() + 15
            while time.monotonic() < deadline and host.poll() is None:
                if predicate():
                    return
                time.sleep(0.2)
            raise RuntimeError("Host did not reach the expected state")

        def ready():
            try:
                return call("provider", "sessions") == []
            except RuntimeError:
                return False

        def wait_ready():
            wait(ready)
            if desktop:
                log = home / "logs/tiktools.log"
                wait(lambda: log.exists() and "WebView frontend-ready" in log.read_text())
            check_inventory(True)

        wait_ready()
        connect = ("provider", "connect", KICK, "s1", "demo")
        call("provider", "disable", KICK)
        call(*connect, reject=True)
        call("provider", "enable", KICK)
        call(*connect)
        wait(lambda: any(s["state"] == "connected" and s["channel"]["roomId"] == "42"
                         and s["reconnectAttempt"] == 1 for s in call("provider", "sessions")))
        wait(lambda: any(v["totalChats"] >= 3 for v in call("points", "leaderboard")["viewers"]))
        call("provider", "disconnect", KICK, "s1")
        wait(lambda: all(s["ended"] for s in call("provider", "sessions")))
        check_points()
        feed = call("api", "call", "ui.feed.backfill", '{"version":1,"after":0}')
        chats = [item["event"] for item in feed["events"] if item["event"]["kind"] == "chat"]
        if feed["gap"] or feed["truncated"] or [chat["msgId"] for chat in chats] != ["m1", "m2", "m3"]:
            raise RuntimeError("Expected three distinct chat entries after reconnect")
        if any(chat["platform"] != f"provider:{KICK}" or chat["sourceType"] != "live.chat" for chat in chats):
            raise RuntimeError("Unexpected feed origin or topic")
        emote, = chats[-1]["emotes"]
        if emote["source"] != "provider" or emote["index"] != 2:
            raise RuntimeError("Expected a provider emote after a UTF-16 surrogate pair")

        call("system", "shutdown")
        if host.wait(timeout=10) != 0:
            raise RuntimeError("Host failed to shut down")
        host = start()
        wait_ready()
        check_points()
        call("provider", "remove", KICK)
        check_inventory(False)
    finally:
        host.terminate()
        try:
            host.wait(timeout=5)
        except subprocess.TimeoutExpired:
            host.kill()
            host.wait()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("cli", type=Path)
    parser.add_argument("--desktop", type=Path, help="Trusted extracted Linux TikTools portable directory")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as folder:
        run(args.cli.resolve(strict=True), Path(folder), args.desktop)
    print("Offline signed provider and host lifecycle passed")
