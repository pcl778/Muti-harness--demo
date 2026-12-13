"""P2: serialized App Server RPC plus continuous, bounded event observation.

The cursor is connection-local; a gap/disconnect requires native history reconciliation.
No automatic approval, retry, or durable exactly-once delivery.
"""
from __future__ import annotations

from collections import deque
import json
import subprocess
import threading
import time
from typing import Sequence

from .adapter import RpcRejected


class EventGap(RuntimeError):
    """Some events are no longer in the connection-local buffer."""


class StdioRpc:
    def __init__(self, command: Sequence[str], cwd: str, timeout: float = 15.0,
                 event_capacity: int = 512):
        if timeout <= 0 or event_capacity <= 0:
            raise ValueError("positive timeout and capacity required")
        self.timeout = timeout
        self._proc = subprocess.Popen(list(command), cwd=cwd,
            stdin=subprocess.PIPE, stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL, text=True, encoding="utf-8", bufsize=1)
        self._closed = False
        self._bad = False
        self._condition = threading.Condition()
        self._call_lock = threading.Lock()
        self._write_lock = threading.Lock()
        self._seq = 0
        self._pending = None
        self._response = None
        self._event_seq = 0
        self._events = deque(maxlen=event_capacity)
        self._reader = threading.Thread(target=self._read, daemon=True)
        self._reader.start()
        try:
            self("initialize", {"clientInfo": {"name": "multi_harness_v0",
                "title": "Multi Harness V0", "version": "0.1.0"}})
            self._write({"method": "initialized"})
        except BaseException:
            self.close()
            raise

    def _fail(self):
        with self._condition:
            self._bad = True
            self._condition.notify_all()

    def _read(self):
        try:
            for line in self._proc.stdout:
                value = json.loads(line)
                if not isinstance(value, dict):
                    raise ValueError("non-object RPC message")
                if "method" in value and "id" in value:
                    # Handle server requests even while no RPC is outstanding.
                    self._write({"id": value["id"], "error": {"code": -32601,
                        "message": "P2 does not authorize server requests"}})
                else:
                    with self._condition:
                        if "method" in value:
                            self._event_seq += 1
                            self._events.append((self._event_seq, value))
                        elif value.get("id") == self._pending and self._pending is not None:
                            self._response = value
                        self._condition.notify_all()
        except (ValueError, OSError, RuntimeError):
            pass
        finally:
            self._fail()

    def _write(self, value):
        with self._write_lock:
            with self._condition:
                if self._closed or self._bad:
                    raise RuntimeError("transport unavailable; reconcile before retry")
            self._proc.stdin.write(json.dumps(value, ensure_ascii=False) + "\n")
            self._proc.stdin.flush()

    @property
    def events(self):
        with self._condition:
            return tuple(v for _, v in self._events)

    def events_since(self, cursor: int, wait: float = 0.0):
        """Return (new cursor, [(seq,event)...]); never silently hide overflow."""
        if cursor < 0 or wait < 0:
            raise ValueError("invalid cursor or wait")
        with self._condition:
            if cursor > self._event_seq:
                raise ValueError("cursor does not belong to this connection")
            deadline = time.monotonic() + wait
            while cursor == self._event_seq and not self._bad and not self._closed:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                self._condition.wait(remaining)
            if self._events and cursor < self._events[0][0] - 1:
                raise EventGap("event history evicted; reconcile native history")
            records = tuple((seq, event) for seq, event in self._events if seq > cursor)
            if not records and (self._bad or self._closed):
                raise RuntimeError("event stream closed; reconcile native history")
            return self._event_seq, records

    def __call__(self, method: str, params: dict) -> dict:
        with self._call_lock:
            with self._condition:
                if self._closed or self._bad:
                    raise RuntimeError("transport unavailable; reconcile before retry")
                self._seq += 1
                rid = self._seq
                self._pending, self._response = rid, None
            try:
                self._write({"id": rid, "method": method, "params": params})
                deadline = time.monotonic() + self.timeout
                with self._condition:
                    while self._response is None:
                        if self._bad or self._closed:
                            raise RuntimeError("transport closed")
                        remaining = deadline - time.monotonic()
                        if remaining <= 0:
                            raise TimeoutError("RPC response unknown")
                        self._condition.wait(remaining)
                    value = self._response
                if "error" in value:
                    code = value["error"].get("code")
                    if code in (-32601, -32602):
                        raise RpcRejected("method or parameters rejected")
                    raise RuntimeError("native outcome requires reconciliation")
                result = value.get("result")
                if not isinstance(result, dict):
                    raise RuntimeError("unexpected native response")
                return result
            except RpcRejected:
                raise
            except Exception:
                self._fail()
                raise
            finally:
                with self._condition:
                    self._pending, self._response = None, None

    def close(self):
        with self._condition:
            if self._closed:
                return
            self._closed = True
            self._condition.notify_all()
        if self._proc.poll() is None:
            self._proc.terminate()
            try:
                self._proc.wait(timeout=3)
            except subprocess.TimeoutExpired:
                self._proc.kill()
                self._proc.wait()
        self._reader.join(timeout=1)
        self._proc.stdin.close()
        self._proc.stdout.close()

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()
