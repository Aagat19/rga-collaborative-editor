"""Socket client and minimal interactive editor for the persistent relay."""

from __future__ import annotations

import argparse
import collections
import json
import secrets
import socket
import threading
from typing import Callable, Deque, Dict, Optional

from crdt_editor import Operation, RGA
from editor import Editor

HANDSHAKE_TIMEOUT = 10.0


class NetworkClient:
    def __init__(self, replica_id: str, host: str, port: int, room: str = "default",
                 on_error: Optional[Callable[[dict], None]] = None) -> None:
        self.crdt = RGA(replica_id)
        self.host, self.port, self.room = host, port, room
        self.socket: Optional[socket.socket] = None
        self.file = None
        self.reader_thread: Optional[threading.Thread] = None
        self.stop_event = threading.Event()
        self.ready_event = threading.Event()
        self.synced_event = threading.Event()
        self.lock = threading.RLock()
        self.send_lock = threading.Lock()
        self._relay_summary: Dict[str, int] = {}
        self.sent_bytes = 0
        self.received_bytes = 0
        self.rejected_operations = 0
        self.errors: Deque[dict] = collections.deque(maxlen=50)
        self.on_error = on_error
        self.outbox: list[Operation] = []

    @property
    def replica_id(self) -> str:
        return self.crdt.replica_id

    def connect(self) -> None:
        """Handshake, download the backlog, then upload what the relay lacks.

        Order matters: we wait for "synced" (the whole backlog has been applied)
        and bump our counter past anything the relay already holds for our
        replica ID *before* the user can create new operations. A restarted
        process that reuses its name therefore cannot reuse an operation ID.
        """
        with self.lock:
            if self.is_connected:
                return
            sock = socket.create_connection((self.host, self.port), timeout=5)
            sock.settimeout(None)
            reader = sock.makefile("rwb")
            self.socket = sock
            self.file = reader
            self.stop_event.clear()
            self.ready_event.clear()
            self.synced_event.clear()
            self._relay_summary = {}
            self.reader_thread = threading.Thread(
                target=self._read_loop, args=(reader,), daemon=True
            )
            self.reader_thread.start()
            hello = {
                "type": "hello",
                "replica": self.crdt.replica_id,
                "room": self.room,
                "summary": self.crdt.summary,
            }
        self.send(hello)
        if not self.synced_event.wait(HANDSHAKE_TIMEOUT):
            self.disconnect()
            raise TimeoutError("relay did not finish the handshake")
        with self.lock:
            relay_summary = dict(self._relay_summary)
            self.crdt.advance_counter(relay_summary.get(self.crdt.replica_id, 0))
            operations = [
                operation for operation in self.crdt.operations.values()
                if operation.op_id.counter
                > relay_summary.get(operation.op_id.replica, 0)
            ]
            operation_ids = {operation.id for operation in operations}
            operations.extend(
                operation for operation in self.outbox
                if operation.id not in operation_ids
            )
            self.outbox.clear()
        # Lamport order is a valid causal order: anchors are uploaded before
        # the characters typed after them.
        for operation in sorted(operations, key=lambda item: (
            item.lamport, item.op_id.replica, item.op_id.counter
        )):
            try:
                self.send({"type": "op", "operation": operation.to_dict()})
            except (OSError, ConnectionError):
                with self.lock:
                    self.outbox.append(operation)
                self._mark_offline(reader)
                break

    def _handle_message(self, message: dict) -> None:
        kind = message.get("type")
        if kind == "op":
            try:
                operation = Operation.from_dict(message.get("operation"))
            except ValueError:
                self.rejected_operations += 1
                return
            self.crdt.apply(operation)
        elif kind == "ready":
            try:
                self._relay_summary = {
                    str(key): int(value)
                    for key, value in (message.get("summary") or {}).items()
                }
            except (TypeError, ValueError, AttributeError):
                self._relay_summary = {}
            self.ready_event.set()
        elif kind == "synced":
            self.synced_event.set()
        elif kind == "error":
            self.errors.append(message)
            if self.on_error is not None:
                self.on_error(message)

    def _read_loop(self, reader) -> None:
        try:
            for raw in reader:
                try:
                    message = json.loads(raw)
                except (json.JSONDecodeError, UnicodeDecodeError):
                    continue
                if not isinstance(message, dict):
                    continue
                with self.lock:
                    self.received_bytes += len(raw)
                    self._handle_message(message)
                if self.stop_event.is_set():
                    break
        except (OSError, ValueError):
            pass
        finally:
            self._mark_offline(reader)

    def _mark_offline(self, reader) -> None:
        with self.lock:
            if self.file is reader:
                self.stop_event.set()
                self.file = None
                self.socket = None

    @property
    def is_connected(self) -> bool:
        with self.lock:
            return self.file is not None and not self.stop_event.is_set()

    def send(self, message: dict) -> None:
        with self.lock:
            if self.file is None:
                raise ConnectionError("client is offline")
            raw = (json.dumps(message, separators=(",", ":")) + "\n").encode()
            writer = self.file
        with self.send_lock:
            writer.write(raw)
            writer.flush()
        with self.lock:
            self.sent_bytes += len(raw)

    def publish(self, operation: Operation) -> None:
        with self.lock:
            self.crdt.apply(operation)
            if self.file is None:
                self.outbox.append(operation)
                return
        try:
            self.send({"type": "op", "operation": operation.to_dict()})
        except (OSError, ConnectionError, ValueError):
            with self.lock:
                self.outbox.append(operation)
                reader = self.file
            self._mark_offline(reader)

    def sync(self) -> None:
        if not self.is_connected:
            raise ConnectionError("client is offline; use reconnect first")
        with self.lock:
            summary = self.crdt.summary
        self.send({"type": "summary", "summary": summary})

    def disconnect(self) -> None:
        with self.lock:
            reader = self.file
            sock = self.socket
            reader_thread = self.reader_thread
            if reader is None:
                return
            self.stop_event.set()
            self.ready_event.clear()
            self.synced_event.clear()
            self.file = None
            self.socket = None
        try:
            with self.send_lock:
                reader.write(b'{"type":"bye"}\n')
                reader.flush()
        except (OSError, ValueError):
            pass
        if sock is not None:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            sock.close()
        try:
            reader.close()
        except (OSError, ValueError):
            pass
        if reader_thread is not None and reader_thread is not threading.current_thread():
            reader_thread.join(timeout=1)
        with self.lock:
            if self.reader_thread is reader_thread:
                self.reader_thread = None

    def insert(self, index: int, value: str) -> Operation:
        with self.lock:
            operation = self.crdt.make_insert(index, value)
        self.publish(operation)
        return operation

    def insert_text(self, index: int, text: str) -> list[Operation]:
        with self.lock:
            operations = self.crdt.make_inserts(index, text)
        for operation in operations:
            self.publish(operation)
        return operations

    def delete(self, index: int) -> Operation:
        with self.lock:
            operation = self.crdt.make_delete(index)
        self.publish(operation)
        return operation

    def text(self) -> str:
        with self.lock:
            return self.crdt.text()

    def document_hash(self) -> str:
        with self.lock:
            return self.crdt.document_hash()


HELP = ("Commands: type TEXT | backspace [N] | move POS | left [N] | right [N] | view | "
        "insert INDEX TEXT | delete INDEX [COUNT] | show | status | "
        "disconnect | reconnect | help | quit")

_editors: "dict[int, Editor]" = {}


def editor_for(client: NetworkClient) -> Editor:
    """One cursor-based editor per client (the CLI's minimal editor)."""
    editor = _editors.get(id(client))
    if editor is None or editor.client is not client:
        editor = _editors[id(client)] = Editor(client)
    return editor


def handle_command(client: NetworkClient, line: str) -> bool:
    """Execute one CLI command; return True only when the process should exit.

    Bad input prints an error instead of crashing the process.
    """
    raw = line.rstrip("\r\n")
    parts = raw.split(maxsplit=2)
    if not parts:
        return False
    command = parts[0]
    editor = editor_for(client)
    try:
        if command == "type" and len(parts) >= 2:
            editor.insert(raw.split(maxsplit=1)[1])
            print(editor.render())
        elif command == "backspace" and len(parts) <= 2:
            editor.backspace(int(parts[1]) if len(parts) == 2 else 1)
            print(editor.render())
        elif command == "move" and len(parts) == 2:
            editor.move(int(parts[1]))
            print(editor.render())
        elif command in ("left", "right") and len(parts) <= 2:
            steps = int(parts[1]) if len(parts) == 2 else 1
            (editor.left if command == "left" else editor.right)(steps)
            print(editor.render())
        elif command == "view":
            print(editor.render())
        elif command == "insert" and len(parts) == 3:
            client.insert_text(int(parts[1]), parts[2])
        elif command == "delete" and len(parts) in (2, 3):
            index = int(parts[1])
            count = int(parts[2]) if len(parts) == 3 else 1
            if count < 1:
                raise ValueError("COUNT must be at least 1")
            for _ in range(count):
                client.delete(index)
        elif command == "show":
            status = "connected" if client.is_connected else "offline"
            print(client.text(), client.document_hash(), status)
        elif command == "status":
            with client.lock:
                print(
                    f"replica={client.replica_id} "
                    f"connected={client.is_connected} outbox={len(client.outbox)} "
                    f"pending={client.crdt.pending_count()} "
                    f"tombstones={client.crdt.tombstone_count()} "
                    f"summary={client.crdt.summary}"
                )
        elif command == "disconnect":
            client.disconnect()
            print("Disconnected from relay; local editing remains enabled.")
        elif command == "reconnect":
            client.connect()
            client.sync()
            print("Reconnected and requested anti-entropy synchronization.")
        elif command == "help":
            print(HELP)
        elif command == "quit":
            return True
        else:
            print(f"error: unknown or incomplete command. {HELP}")
    except (ValueError, IndexError) as error:
        print(f"error: {error}")
    except (OSError, TimeoutError, ConnectionError) as error:
        print(f"error: relay unavailable ({error}); still working offline")
    return False


def main() -> None:
    parser = argparse.ArgumentParser(description="Minimal network CRDT editor")
    parser.add_argument("name", help="display name, e.g. alice")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8765)
    parser.add_argument("--room", default="default")
    parser.add_argument(
        "--replica-id",
        help="exact replica ID (default: NAME plus a random per-session suffix, "
             "so a restarted or duplicate process can never reuse operation IDs)",
    )
    parser.add_argument("--machine", action="store_true")
    args = parser.parse_args()
    replica_id = args.replica_id or f"{args.name}-{secrets.token_hex(3)}"

    def report_error(message: dict) -> None:
        print(f"relay error [{message.get('code')}]: {message.get('detail')}", flush=True)

    client = NetworkClient(replica_id, args.host, args.port, args.room, on_error=report_error)
    try:
        client.connect()
        print(f"Connected as {replica_id} in room {args.room!r}. {HELP}", flush=True)
    except (OSError, TimeoutError) as error:
        print(f"Relay unavailable ({error}); working offline as {replica_id}. "
              f"Use 'reconnect' later. {HELP}", flush=True)
    try:
        while True:
            if args.machine:
                print("READY", flush=True)
            try:
                line = input("> ")
            except EOFError:
                break
            if handle_command(client, line):
                break
    finally:
        client.disconnect()


if __name__ == "__main__":
    main()
