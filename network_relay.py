"""Persistent TCP relay for three (or more) collaborative CRDT clients.

Protocol: newline-delimited JSON messages.

    client -> relay   {"type":"hello","replica":R,"room":ROOM,"summary":{...}}
    relay  -> client  {"type":"ready","summary":{...},"stored_bytes":N}
    relay  -> client  {"type":"op","operation":{...}}      (zero or more: backlog)
    relay  -> client  {"type":"synced"}                     (backlog finished)
    client -> relay   {"type":"op","operation":{...}}
    client -> relay   {"type":"summary","summary":{...}}    (anti-entropy request)
    relay  -> client  {"type":"error","code":C,"detail":D}
    client -> relay   {"type":"bye"}

The relay never interprets the document. It stores every operation once in
SQLite (keyed by room, replica, counter), forwards new operations to the other
connected peers, and answers "what am I missing?" from a client's version vector.
"""

from __future__ import annotations

import argparse
import json
import queue
import socket
import socketserver
import sqlite3
import threading
from typing import Dict, List, Optional, Tuple

from crdt_editor import MAX_REPLICA_ID_LENGTH, Operation

MAX_LINE_BYTES = 64 * 1024        # one operation is ~100 bytes; anything huge is abuse
SEND_QUEUE_LIMIT = 50_000         # messages buffered for one slow peer before dropping it


class ProtocolError(ValueError):
    def __init__(self, code: str, detail: str = "") -> None:
        super().__init__(detail or code)
        self.code = code
        self.detail = detail or code


def parse_summary(raw: object) -> Dict[str, int]:
    if raw is None:
        return {}
    if not isinstance(raw, dict):
        raise ProtocolError("invalid_summary", "summary must be an object")
    result: Dict[str, int] = {}
    for key, value in raw.items():
        if not isinstance(key, str) or isinstance(value, bool) or not isinstance(value, int) or value < 0:
            raise ProtocolError("invalid_summary", "summary must map replica -> non-negative int")
        result[key] = value
    return result


def parse_name(raw: object, field_name: str, default: Optional[str] = None) -> str:
    if raw is None and default is not None:
        return default
    if not isinstance(raw, str) or not raw or len(raw) > MAX_REPLICA_ID_LENGTH:
        raise ProtocolError("invalid_hello", f"{field_name} must be a non-empty string")
    return raw


class OperationStore:
    """Append-only SQLite operation log. Thread-safe via one lock."""

    def __init__(self, path: str) -> None:
        self.db = sqlite3.connect(path, check_same_thread=False)
        # WAL + NORMAL: no fsync per keystroke, still crash-consistent.
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=NORMAL")
        self.db.execute(
            "CREATE TABLE IF NOT EXISTS operations (room TEXT NOT NULL, "
            "replica TEXT NOT NULL, counter INTEGER NOT NULL, payload TEXT NOT NULL, "
            "PRIMARY KEY(room, replica, counter))"
        )
        self.db.commit()
        self.lock = threading.Lock()

    def put(self, room: str, operation: Operation) -> str:
        """Store an operation. Returns "stored", "duplicate" or "conflict".

        "conflict" means the same (replica, counter) ID already exists with
        *different* content: two writers are using one replica ID. The new
        operation is refused instead of being silently dropped.
        """
        with self.lock:
            existing = self.db.execute(
                "SELECT payload FROM operations WHERE room = ? AND replica = ? AND counter = ?",
                (room, operation.op_id.replica, operation.op_id.counter),
            ).fetchone()
            if existing is not None:
                try:
                    same = Operation.from_dict(json.loads(existing[0])).content_key() == operation.content_key()
                except ValueError:
                    same = False
                return "duplicate" if same else "conflict"
            self.db.execute(
                "INSERT INTO operations VALUES (?, ?, ?, ?)",
                (room, operation.op_id.replica, operation.op_id.counter,
                 json.dumps(operation.to_dict(), sort_keys=True)),
            )
            self.db.commit()
            return "stored"

    def missing(self, room: str, summary: Dict[str, int]) -> List[Operation]:
        """Operations the client lacks, in the order the relay received them.

        Uses the (room, replica, counter) primary key: one indexed range query per
        replica instead of loading the whole room log into Python.
        """
        with self.lock:
            replicas = [row[0] for row in self.db.execute(
                "SELECT DISTINCT replica FROM operations WHERE room = ?", (room,)
            )]
            rows: List[Tuple[int, str]] = []
            for replica in replicas:
                rows.extend(self.db.execute(
                    "SELECT rowid, payload FROM operations "
                    "WHERE room = ? AND replica = ? AND counter > ?",
                    (room, replica, summary.get(replica, 0)),
                ).fetchall())
        rows.sort()  # rowid = arrival order at the relay, which respects causality
        result: List[Operation] = []
        for _, payload in rows:
            try:
                result.append(Operation.from_dict(json.loads(payload)))
            except ValueError:
                continue  # never let one corrupt row break synchronization
        return result

    def summary(self, room: str) -> Dict[str, int]:
        """Contiguous counter prefix per replica (the relay's version vector)."""
        with self.lock:
            stats = self.db.execute(
                "SELECT replica, MAX(counter), COUNT(*) FROM operations "
                "WHERE room = ? GROUP BY replica", (room,)
            ).fetchall()
            result: Dict[str, int] = {}
            for replica, highest, count in stats:
                if highest == count:  # counters 1..highest all present
                    result[replica] = highest
                    continue
                known = {row[0] for row in self.db.execute(
                    "SELECT counter FROM operations WHERE room = ? AND replica = ?",
                    (room, replica),
                )}
                prefix = 0
                while prefix + 1 in known:
                    prefix += 1
                result[replica] = prefix
        return result

    def bytes(self, room: str) -> int:
        with self.lock:
            row = self.db.execute(
                "SELECT COALESCE(SUM(length(payload)), 0) FROM operations WHERE room = ?",
                (room,),
            ).fetchone()
        return int(row[0])

    def close(self) -> None:
        with self.lock:
            self.db.close()


class RelayServer(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(self, address: tuple[str, int], database: str) -> None:
        self.store = OperationStore(database)
        self.peers: dict[str, set["RelayHandler"]] = {}
        self.peers_lock = threading.Lock()
        super().__init__(address, RelayHandler)

    def register(self, handler: "RelayHandler", room: str) -> None:
        stale: list["RelayHandler"] = []
        with self.peers_lock:
            peers = self.peers.setdefault(room, set())
            stale = [peer for peer in peers if peer.replica == handler.replica]
            peers.difference_update(stale)
            peers.add(handler)
        for peer in stale:  # an old connection of the same replica: close it
            peer.close_connection()

    def unregister(self, handler: "RelayHandler", room: str | None) -> None:
        if room is None:
            return
        with self.peers_lock:
            self.peers.get(room, set()).discard(handler)

    def broadcast(self, sender: "RelayHandler", operation: Operation) -> None:
        with self.peers_lock:
            peers = list(self.peers.get(sender.room or "", set()))
        message = {"type": "op", "operation": operation.to_dict()}
        for peer in peers:
            if peer is not sender:
                peer.send(message)  # non-blocking: goes into that peer's queue


class RelayHandler(socketserver.StreamRequestHandler):
    """One thread reads from the socket; a second thread writes from a queue.

    Broadcasting only enqueues, so one slow or stalled client can never block the
    thread of the client who typed. A client whose queue overflows is
    disconnected; on reconnect it catches up through anti-entropy.
    """

    server: RelayServer

    def setup(self) -> None:
        super().setup()
        self.room: str | None = None
        self.replica: str | None = None
        self.outgoing: "queue.Queue[Optional[bytes]]" = queue.Queue(maxsize=SEND_QUEUE_LIMIT)
        self.closed = threading.Event()
        self.writer = threading.Thread(target=self._write_loop, daemon=True)
        self.writer.start()

    def _write_loop(self) -> None:
        while True:
            item = self.outgoing.get()
            if item is None:
                return
            try:
                self.wfile.write(item)
                while True:  # batch whatever else is already queued, then flush once
                    try:
                        extra = self.outgoing.get_nowait()
                    except queue.Empty:
                        break
                    if extra is None:
                        self.wfile.flush()
                        return
                    self.wfile.write(extra)
                self.wfile.flush()
            except (OSError, ValueError):
                self.close_connection()
                return

    def send(self, message: dict) -> None:
        if self.closed.is_set():
            return
        encoded = (json.dumps(message, separators=(",", ":")) + "\n").encode()
        try:
            self.outgoing.put_nowait(encoded)
        except queue.Full:
            self.close_connection()  # slow consumer: drop it, it will resync later

    def send_error(self, code: str, detail: str = "") -> None:
        self.send({"type": "error", "code": code, "detail": detail or code})

    def close_connection(self) -> None:
        if self.closed.is_set():
            return
        self.closed.set()
        try:
            self.request.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass

    def handle(self) -> None:
        try:
            while not self.closed.is_set():
                try:
                    line = self.rfile.readline(MAX_LINE_BYTES + 1)
                except (OSError, ValueError):
                    break
                if not line:
                    break
                if len(line) > MAX_LINE_BYTES:
                    self.send_error("message_too_large")
                    break  # cannot find the next message boundary safely
                try:
                    message = json.loads(line)
                except (json.JSONDecodeError, UnicodeDecodeError):
                    continue  # ignore garbage lines
                if not isinstance(message, dict):
                    continue
                try:
                    if self.dispatch(message):
                        break
                except ProtocolError as error:
                    self.send_error(error.code, error.detail)
                except ValueError as error:
                    self.send_error("invalid_operation", str(error))
        finally:
            self.server.unregister(self, self.room)

    def dispatch(self, message: dict) -> bool:
        """Handle one message; return True when the connection should end."""
        kind = message.get("type")
        if kind == "hello":
            replica = parse_name(message.get("replica"), "replica")
            room = parse_name(message.get("room"), "room", default="default")
            summary = parse_summary(message.get("summary"))
            self.room, self.replica = room, replica
            self.server.register(self, room)
            self.send({
                "type": "ready",
                "stored_bytes": self.server.store.bytes(room),
                "summary": self.server.store.summary(room),
            })
            self.send_missing(summary)
            self.send({"type": "synced"})
        elif kind == "op":
            if self.room is None:
                raise ProtocolError("hello_required", "send hello before operations")
            operation = Operation.from_dict(message.get("operation"))
            outcome = self.server.store.put(self.room, operation)
            if outcome == "stored":
                self.server.broadcast(self, operation)
            elif outcome == "conflict":
                raise ProtocolError(
                    "id_conflict",
                    f"operation id {list(operation.id)} already exists with different "
                    "content; this replica ID is being reused",
                )
        elif kind == "summary":
            if self.room is None:
                raise ProtocolError("hello_required", "send hello before summary")
            self.send_missing(parse_summary(message.get("summary")))
            self.send({"type": "synced"})
        elif kind == "bye":
            return True
        else:
            raise ProtocolError("unknown_type", f"unknown message type {kind!r}")
        return False

    def send_missing(self, summary: Dict[str, int]) -> None:
        if self.room is None:
            return
        for operation in self.server.store.missing(self.room, summary):
            self.send({"type": "op", "operation": operation.to_dict()})

    def finish(self) -> None:
        # Let the writer drain, then stop it before the stream objects close.
        while True:
            try:
                self.outgoing.put_nowait(None)
                break
            except queue.Full:
                try:
                    self.outgoing.get_nowait()
                except queue.Empty:
                    pass
        self.writer.join(timeout=2)
        try:
            super().finish()
        except (OSError, ValueError):
            pass


def main() -> None:
    parser = argparse.ArgumentParser(description="Persistent CRDT relay")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8765)
    parser.add_argument("--database", default="relay.sqlite3")
    args = parser.parse_args()
    server = RelayServer((args.host, args.port), args.database)
    print(f"relay listening on {args.host}:{args.port}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.shutdown()
        server.server_close()
        server.store.close()


if __name__ == "__main__":
    main()
