"""Minimal serialized Codex App Server stdio transport for P2 probes.

Not a production event subscriber. On ambiguity, close and reconcile rather
than replay. No automatic approval or authentication changes.
"""
from __future__ import annotations

from collections import deque
import json
import queue
import subprocess
import threading
import time
from typing import Sequence

from .adapter import RpcRejected


class StdioRpc:
    def __init__(self, command: Sequence[str], cwd: str, timeout: float = 15.0):
        if timeout <= 0:
            raise ValueError("timeout must be positive")
        self.timeout = timeout
        self._proc = subprocess.Popen(list(command), cwd=cwd,
            stdin=subprocess.PIPE, stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL, text=True, encoding="utf-8", bufsize=1)
        self._inbox = queue.Queue(maxsize=2048)
        self._closed = False
        self._bad = threading.Event()
        self._lock = threading.Lock()
        self._seq = 0
        self.events = deque(maxlen=512)  # diagnostics only; not a durable cursor
        self._reader = threading.Thread(target=self._read, daemon=True)
        self._reader.start()
        try:
            self("initialize", {"clientInfo": {"name": "multi_harness_v0",
                "title": "Multi Harness V0", "version": "0.1.0"}})
            self._write({"method": "initialized"})
        except BaseException:
            self.close()
            raise

    def _read(self):
        try:
            for line in self._proc.stdout:
                value = json.loads(line)
                if not isinstance(value, dict):
                    raise ValueError("non-object RPC message")
                self._inbox.put_nowait(value)
        except (ValueError, OSError, queue.Full):
            self._bad.set()
        finally:
            self._bad.set()

    def _write(self, value):
        if self._closed or self._bad.is_set():
            raise RuntimeError("transport unavailable; reconcile before retry")
        self._proc.stdin.write(json.dumps(value, ensure_ascii=False) + "\n")
        self._proc.stdin.flush()

    def __call__(self, method: str, params: dict) -> dict:
        with self._lock:
            if self._closed or self._bad.is_set():
                raise RuntimeError("transport unavailable; reconcile before retry")
            self._seq += 1
            rid = self._seq
            try:
                self._write({"id": rid, "method": method, "params": params})
                deadline = time.monotonic() + self.timeout
                while time.monotonic() < deadline:
                    try:
                        value = self._inbox.get(timeout=min(0.1, max(0.001, deadline-time.monotonic())))
                    except queue.Empty:
                        if self._bad.is_set():
                            raise RuntimeError("transport closed")
                        continue
                    if "method" in value and "id" in value:
                        self._write({"id": value["id"], "error": {"code": -32601,
                            "message": "P2 probe does not authorize server requests"}})
                    elif "method" in value:
                        self.events.append(value)
                    elif value.get("id") == rid:
                        if "error" in value:
                            code = value["error"].get("code")
                            if code in (-32601, -32602):
                                raise RpcRejected("method or parameters rejected")
                            raise RuntimeError("native outcome requires reconciliation")
                        result = value.get("result")
                        if not isinstance(result, dict):
                            raise RuntimeError("unexpected native response")
                        return result
                raise TimeoutError("RPC response unknown")
            except RpcRejected:
                raise
            except Exception:
                self._bad.set()
                raise

    def close(self):
        if self._closed:
            return
        self._closed = True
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
