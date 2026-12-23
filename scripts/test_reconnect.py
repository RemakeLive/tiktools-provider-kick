"""Offline protocol checks for the manual guest pilot."""
import io
import json
import unittest
from types import SimpleNamespace

from reconnect import check


def pilot(*states):
    def frame(item):
        body = json.dumps(item).encode()
        return len(body).to_bytes(4, "big") + body

    messages = [dict(kind="session_start", stream="pilot", channel=dict(id="demo", roomId="42"))]
    for state, attempt in states:
        messages.append(dict(kind="session_state", stream="pilot", state=state,
                             reconnectAttempt=attempt, retryAfterMs=1000 << (attempt - 1)))
    frames = frame(dict(kind="hello", protocol=1, id="org.remakelive.kick"))
    frames += frame(dict(kind="batch", batch=dict(messages=messages)))
    child = SimpleNamespace(stdin=io.BytesIO(), stdout=io.BytesIO(frames), wait=lambda timeout: 0)
    check(child, "demo")
    return child.stdin.closed


class GuestPilot(unittest.TestCase):
    def test_success_requires_matching_attempt_and_closes_stdin(self):
        self.assertTrue(pilot(("reconnecting", 1), ("connected", 1)))
        self.assertTrue(pilot(("reconnecting", 1), ("reconnecting", 2), ("connected", 2)))

    def test_rejects_missing_skipped_and_mismatched_retries(self):
        for states in [[("connected", 1)], [("reconnecting", 2), ("connected", 2)],
                       [("reconnecting", 1), ("connected", 2)],
                       [("reconnecting", n) for n in range(1, 5)] + [("connected", 4)]]:
            with self.subTest(states=states), self.assertRaises(RuntimeError):
                pilot(*states)


if __name__ == "__main__":
    unittest.main()
