"""P2 App Server stdio: bounded, independent read/write paths.

POSIX pipe transport (macOS V1). No durable cursor, automatic retry, or
automatic approval. Any lost continuity requires native reconciliation.
"""
from __future__ import annotations

from collections import deque
from dataclasses import dataclass
import json
import math
import os
import select
import subprocess
import threading
import time
from typing import Sequence
from uuid import uuid4

from .adapter import RpcRejected


class EventGap(RuntimeError):
    """Event continuity is unknown; reconcile against native history."""


@dataclass(frozen=True)
class EventCursor:
    epoch: str
    seq: int


def _finite(value, positive=False):
    return (type(value) in (int, float) and math.isfinite(value)
            and (value > 0 if positive else value >= 0))


class StdioRpc:
    def __init__(self, command: Sequence[str], cwd: str, timeout: float = 15.0,
                 event_capacity: int = 512, *, event_byte_capacity: int = 4 << 20,
                 max_frame_bytes: int = 16 << 20, outbound_capacity: int = 64,
                 outbound_byte_capacity: int = 16 << 20, experimental_api: bool = False):
        limits = (event_capacity, event_byte_capacity, max_frame_bytes,
                  outbound_capacity, outbound_byte_capacity)
        if not _finite(timeout, True) or any(type(n) is not int or n <= 0 for n in limits):
            raise ValueError("finite positive timeout and integer limits required")
        if type(experimental_api) is not bool:
            raise ValueError("experimental_api must be bool")
        if os.name != "posix":
            raise RuntimeError("nonblocking pipe transport is currently POSIX only")
        self.timeout = timeout
        self._epoch = uuid4().hex
        self._max_frame_bytes = max_frame_bytes
        self._event_capacity = event_capacity
        self._event_byte_capacity = event_byte_capacity
        self._outbound_capacity = outbound_capacity
        self._outbound_byte_capacity = outbound_byte_capacity
        self._proc = subprocess.Popen(list(command), cwd=cwd, stdin=subprocess.PIPE,
            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, bufsize=0)
        self._condition = threading.Condition()
        self._call_lock = threading.Lock()
        self._close_lock = threading.Lock()
        self._closed = False
        self._bad = False
        self._gap_reason = "event stream closed"
        self._seq = 0
        self._pending = None
        self._response = None
        self._event_seq = 0
        self._event_bytes = 0
        self._events = deque()
        self._writes = deque()
        self._write_bytes = 0
        self._write_count = 0
        self._reader = None
        self._writer = None
        try:
            os.set_blocking(self._proc.stdin.fileno(), False)
            os.set_blocking(self._proc.stdout.fileno(), False)
            self._writer = threading.Thread(target=self._write_loop, daemon=True)
            self._reader = threading.Thread(target=self._read_loop, daemon=True)
            self._writer.start()
            self._reader.start()
            init = {"clientInfo": {"name": "multi_harness_v0",
                "title": "Multi Harness V0", "version": "0.1.0"}}
            if experimental_api:
                init["capabilities"] = {"experimentalApi": True}
            self("initialize", init)
            self._enqueue({"method": "initialized"})
        except BaseException:
            self.close()
            raise

    def _fail(self, reason="event stream closed"):
        with self._condition:
            if not self._bad and not self._closed:
                self._bad = True
                self._gap_reason = reason
            self._condition.notify_all()

    def _stopping(self):
        with self._condition:
            return self._bad or self._closed

    def _enqueue(self, value):
        frame = (json.dumps(value, ensure_ascii=False) + "\n").encode("utf-8")
        with self._condition:
            if self._closed or self._bad:
                raise RuntimeError("transport unavailable; reconcile before retry")
            if (len(frame) > self._max_frame_bytes
                    or self._write_count >= self._outbound_capacity
                    or self._write_bytes + len(frame) > self._outbound_byte_capacity):
                self._fail("outbound frame or queue limit exceeded")
                raise RuntimeError("outbound limit; reconcile native outcome")
            self._writes.append((frame, time.monotonic() + self.timeout))
            self._write_bytes += len(frame)
            self._write_count += 1
            self._condition.notify_all()

    def _write_loop(self):
        try:
            fd = self._proc.stdin.fileno()
            while True:
                with self._condition:
                    while not self._writes and not (self._bad or self._closed):
                        self._condition.wait()
                    if self._bad or self._closed:
                        return
                    frame, deadline = self._writes.popleft()
                view = memoryview(frame)
                while view:
                    if self._stopping():
                        return
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise TimeoutError("native outbound pipe backpressure")
                    _, ready, _ = select.select([], [fd], [], min(0.1, remaining))
                    if not ready:
                        continue
                    try:
                        written = os.write(fd, view)
                    except BlockingIOError:
                        continue
                    if written <= 0:
                        raise OSError("pipe closed")
                    view = view[written:]
                with self._condition:
                    self._write_count -= 1
                    self._write_bytes -= len(frame)
                    self._condition.notify_all()
        except TimeoutError:
            self._fail("native outbound pipe backpressure timeout")
        except (OSError, ValueError, RuntimeError):
            self._fail("native outbound pipe failed")

    def _handle_frame(self, line):
        value = json.loads(line)
        if not isinstance(value, dict):
            raise ValueError("non-object RPC message")
        if "method" in value:
            if not isinstance(value["method"], str):
                raise ValueError("invalid native method")
            if value.get("id") is not None:
                # Never perform synchronous writes on the reader thread.
                self._enqueue({"id": value["id"], "error": {"code": -32601,
                    "message": "P2 does not authorize server requests"}})
                return
            with self._condition:
                self._event_seq += 1
                self._events.append((self._event_seq, line))
                self._event_bytes += len(line)
                while (len(self._events) > self._event_capacity
                       or self._event_bytes > self._event_byte_capacity):
                    self._event_bytes -= len(self._events.popleft()[1])
                self._condition.notify_all()
            return
        with self._condition:
            if (self._pending is not None and type(value.get("id")) is int
                    and value["id"] == self._pending):
                if self._response is not None:
                    raise ValueError("duplicate pending RPC response")
                self._response = value
                self._condition.notify_all()

    def _read_loop(self):
        reason = "native event stream closed"
        try:
            fd = self._proc.stdout.fileno()
            buffer = bytearray()
            while not self._stopping():
                ready, _, _ = select.select([fd], [], [], 0.1)
                if not ready:
                    continue
                try:
                    chunk = os.read(fd, 65536)
                except BlockingIOError:
                    continue
                if not chunk:
                    if buffer:
                        reason = "incomplete native RPC frame"
                    break
                buffer.extend(chunk)
                while True:
                    newline = buffer.find(b"\n")
                    if newline < 0:
                        if len(buffer) >= self._max_frame_bytes:
                            raise ValueError("oversized native RPC frame")
                        break
                    if newline + 1 > self._max_frame_bytes:
                        raise ValueError("oversized native RPC frame")
                    line = bytes(buffer[:newline + 1])
                    del buffer[:newline + 1]
                    self._handle_frame(line)
                    if self._stopping():
                        return
        except UnicodeError:
            reason = "invalid UTF-8 native RPC frame"
        except ValueError as exc:
            reason = ("oversized native RPC frame" if "oversized" in str(exc)
                      else "malformed native RPC frame")
        except (OSError, RuntimeError):
            reason = "native event transport failed"
        finally:
            self._fail(reason)

    @property
    def events(self):
        """Diagnostic snapshot only. Use the epoch cursor for gap detection."""
        with self._condition:
            snapshot = tuple(self._events)
        return tuple(json.loads(line) for _, line in snapshot)

    @property
    def epoch(self):
        return self._epoch

    @property
    def event_cursor(self) -> EventCursor:
        with self._condition:
            return EventCursor(self._epoch, self._event_seq)

    def events_since(self, cursor: EventCursor, wait: float = 0.0):
        if not isinstance(cursor, EventCursor):
            raise ValueError("typed EventCursor required")
        if cursor.epoch != self._epoch:
            raise EventGap("connection epoch changed; reconcile native history")
        if type(cursor.seq) is not int or cursor.seq < 0 or not _finite(wait):
            raise ValueError("invalid cursor or wait")
        with self._condition:
            if cursor.seq > self._event_seq:
                raise ValueError("cursor does not belong to this connection")
            deadline = time.monotonic() + wait
            while cursor.seq == self._event_seq and not self._bad and not self._closed:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                self._condition.wait(remaining)
            if self._bad or self._closed:
                raise EventGap(f"{self._gap_reason}; reconcile native history")
            if cursor.seq < self._event_seq - len(self._events):
                raise EventGap("event history evicted; reconcile native history")
            snapshot = tuple(item for item in self._events if item[0] > cursor.seq)
            tail = self._event_seq
        return EventCursor(self._epoch, tail), tuple((seq, json.loads(line))
                                                    for seq, line in snapshot)

    def __call__(self, method: str, params: dict) -> dict:
        with self._call_lock:
            with self._condition:
                if self._closed or self._bad:
                    raise RuntimeError("transport unavailable; reconcile before retry")
                self._seq += 1
                rid = self._seq
                self._pending, self._response = rid, None
            try:
                self._enqueue({"id": rid, "method": method, "params": params})
                deadline = time.monotonic() + self.timeout
                with self._condition:
                    while self._response is None:
                        if self._bad or self._closed:
                            raise RuntimeError(self._gap_reason)
                        remaining = deadline - time.monotonic()
                        if remaining <= 0:
                            raise TimeoutError("RPC response unknown")
                        self._condition.wait(remaining)
                    value = self._response
                if "error" in value:
                    error = value["error"]
                    if not isinstance(error, dict) or "result" in value:
                        raise RuntimeError("malformed native RPC error")
                    if (method == "thread/resume" and error.get("message") ==
                            f"thread {params.get('threadId')} already has an active writer"):
                        raise RuntimeError("thread/resume blocked: another native writer is active")
                    if error.get("code") in (-32601, -32602):
                        raise RpcRejected("method or parameters rejected")
                    raise RuntimeError("native outcome requires reconciliation")
                result = value.get("result")
                if not isinstance(result, dict):
                    raise RuntimeError("unexpected native response")
                return result
            except RpcRejected:
                raise
            except Exception:
                self._fail("RPC failed; native outcome requires reconciliation")
                raise
            finally:
                with self._condition:
                    self._pending, self._response = None, None

    def close(self):
        with self._close_lock:
            with self._condition:
                if self._closed:
                    return
                self._closed = True
                self._condition.notify_all()
            if self._proc.poll() is None:
                try:
                    self._proc.terminate()
                except ProcessLookupError:
                    pass
                try:
                    self._proc.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    self._proc.kill()
                    self._proc.wait(timeout=3)
            for thread in (self._reader, self._writer):
                if thread is not None and thread.ident is not None:
                    thread.join(timeout=1)
            self._proc.stdin.close()
            self._proc.stdout.close()

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()
