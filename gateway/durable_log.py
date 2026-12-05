"""
Durable gateway log (write-ahead log)
CECS 327 - Milestone 5

The coordinator inside the gateway is the only process that knows the full
update history (needed to replay updates to a member that fell behind) and the
outcome of every transaction (needed so a client retry is not applied twice).
Before Milestone 5 both lived only in memory, so after a gateway restart a
member that was behind could not be caught up, and a retried transaction would
have been applied a second time.

This module keeps them in an append-only file. Every record is one JSON object
per line (the same framing as the wire protocol) and is flushed and fsync'ed
before the coordinator acts on it:

    {"kind": "update", "update_id": 7, "txn_id": "txn-..." or null, "msg": {...index_update...}}
    {"kind": "txn", "txn_id": "txn-...", "reply": {...txn_result...}}

The "update" record is the commit record. It is written after every member voted
yes and before any member is sent the update, so once it is on disk the update
is decided and a restarted gateway finishes it by replay. A transaction with no
record at all was never decided and is treated as aborted (presumed abort).

Default file: logs/gateway_wal.jsonl. Set GATEWAY_WAL_PATH to use another file.
"""
import json
import logging
import os
import threading

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DEFAULT_PATH = os.path.join(ROOT, "logs", "gateway_wal.jsonl")

log = logging.getLogger("durable_log")


class LogWriteError(Exception):
    """The record could not be made durable, so the caller must not act on it."""


class DurableLog:
    def __init__(self, path=None):
        self.path = path or os.environ.get("GATEWAY_WAL_PATH") or DEFAULT_PATH
        self._lock = threading.Lock()

    def load(self):
        """Read every complete record. A torn last line (crash mid-write) is cut off."""
        with self._lock:
            try:
                with open(self.path, "rb") as f:
                    data = f.read()
            except FileNotFoundError:
                return []
            end = data.rfind(b"\n") + 1
            if end < len(data):
                log.warning("WAL %s ends with a partial record (%d bytes), removing it",
                            self.path, len(data) - end)
                with open(self.path, "r+b") as f:
                    f.truncate(end)
                    f.flush()
                    os.fsync(f.fileno())
                data = data[:end]
        records = []
        for number, line in enumerate(data.decode("utf-8", errors="replace").splitlines(), 1):
            if not line.strip():
                continue
            try:
                record = json.loads(line)
            except json.JSONDecodeError:
                log.warning("WAL %s line %d is unreadable, skipped", self.path, number)
                continue
            if isinstance(record, dict):
                records.append(record)
        return records

    def append(self, record):
        """Write one record and wait until the OS reports it is on disk."""
        data = (json.dumps(record) + "\n").encode("utf-8")
        with self._lock:
            try:
                os.makedirs(os.path.dirname(self.path), exist_ok=True)
                with open(self.path, "ab") as f:
                    f.write(data)
                    f.flush()
                    os.fsync(f.fileno())
            except OSError as error:
                raise LogWriteError(f"could not write {self.path}: {error}") from error

    def reset(self):
        """Start a new, empty log. The old one is kept next to it as <name>.prev."""
        with self._lock:
            if os.path.exists(self.path):
                os.replace(self.path, self.path + ".prev")
                log.warning("WAL %s archived to %s.prev; starting a new log", self.path, self.path)
