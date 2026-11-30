"""Regression tests for the hardening pass: identity, performance, compaction,
protocol validation, cursor stability and CLI robustness."""

import io
import json
import os
import random
import socket
import tempfile
import threading
import time
import unittest
from contextlib import redirect_stdout

from crdt_editor import HEAD, Client, Operation, Relay, RGA
from editor import Editor
from network_client import NetworkClient, handle_command
from network_relay import MAX_LINE_BYTES, OperationStore, RelayServer


def wait_until(predicate, timeout=3.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.02)
    return predicate()


class IncrementalOrderTests(unittest.TestCase):
    """The fast incremental order must equal the slow tree-walk definition."""

    def test_incremental_order_matches_reference_tree_walk(self):
        for seed in range(40):
            rng = random.Random(seed)
            sources = [RGA(name) for name in ("a", "b", "c")]
            history = []
            for _ in range(60):
                source = rng.choice(sources)
                if len(source) and rng.random() < 0.3:
                    operation = source.make_delete(rng.randrange(len(source)))
                elif rng.random() < 0.3:
                    operation_list = source.make_inserts(
                        rng.randrange(len(source) + 1), rng.choice(["ab", "xyz", "Q"]))
                    for operation in operation_list[:-1]:
                        source.apply(operation)
                        history.append(operation)
                    operation = operation_list[-1]
                else:
                    operation = source.make_insert(rng.randrange(len(source) + 1), rng.choice("xyz"))
                source.apply(operation)
                history.append(operation)
                if rng.random() < 0.4:  # partial, out-of-order gossip between replicas
                    other = rng.choice(sources)
                    for known in rng.sample(history, k=min(len(history), 5)):
                        other.apply(known)
            rng.shuffle(history)
            replicas = [RGA(name) for name in ("r1", "r2")]
            for operation in history + history:
                for replica in replicas:
                    replica.apply(operation)
            for replica in replicas + sources:
                if replica.pending_count() == 0:
                    self.assertEqual(replica.all_ids(), replica.reference_order())
                    self.assertEqual(
                        replica.visible_ids(),
                        [n for n in replica.reference_order() if not replica.nodes[n][2]],
                    )
            self.assertEqual(replicas[0].text(), replicas[1].text())

    def test_typing_five_thousand_characters_is_fast(self):
        replica = RGA("fast")
        started = time.perf_counter()
        for index in range(5000):
            replica.apply(replica.make_insert(index, "x"))
        for _ in range(1000):  # and typing in the middle
            replica.apply(replica.make_insert(2500, "y"))
        self.assertLess(time.perf_counter() - started, 3.0)
        self.assertEqual(len(replica), 6000)

    def test_summary_tracks_gaps_and_fills_them(self):
        source = RGA("s")
        operations = source.make_inserts(0, "abc")
        replica = RGA("r")
        replica.apply(Operation.from_dict({**operations[2].to_dict()}))  # pending (no anchor)
        replica.apply(operations[0])
        self.assertEqual(replica.summary, {"s": 1})
        replica.apply(operations[1])
        self.assertEqual(replica.summary, {"s": 3})
        self.assertEqual(replica.text(), "abc")


class CompactionTests(unittest.TestCase):
    def test_compaction_frees_operations_and_ignores_late_duplicates(self):
        replica = RGA("a")
        insert = replica.make_insert(0, "x")
        replica.apply(insert)
        delete = replica.make_delete(0)
        replica.apply(delete)
        summaries = {"a": replica.summary}
        self.assertEqual(replica.safe_compact(summaries, summaries), 1)
        self.assertEqual(replica.operations, {})
        self.assertFalse(replica.apply(insert))   # duplicate: must not resurrect
        self.assertFalse(replica.apply(delete))
        self.assertEqual(replica.text(), "")

    def test_concurrent_delete_of_compacted_node_is_a_noop(self):
        a, b = RGA("a"), RGA("b")
        insert = a.make_insert(0, "x")
        a.apply(insert)
        b.apply(insert)
        delete_a, delete_b = a.make_delete(0), b.make_delete(0)
        a.apply(delete_a)
        b.apply(delete_b)
        a.apply(delete_b)
        b.apply(delete_a)
        summaries = {"a": a.summary, "b": b.summary}
        self.assertEqual(a.safe_compact(summaries, summaries), 1)
        self.assertEqual(a.pending_count(), 0)
        self.assertEqual(a.text(), b.text())

    def test_compaction_waits_for_inserts_still_in_flight(self):
        """X anchored on a char before seeing its delete; L has not got X's insert."""
        a, x, local = RGA("a"), RGA("x"), RGA("l")
        n = a.make_insert(0, "n")
        for replica in (a, x, local):
            replica.apply(n)
        child = x.make_insert(1, "c")  # anchored on n, created before the delete
        x.apply(child)
        delete = a.make_delete(0)
        for replica in (a, x, local):
            replica.apply(delete)
        summaries = {"a": a.summary, "x": x.summary, "l": local.summary}
        self.assertEqual(local.safe_compact(summaries, summaries), 0)
        local.apply(child)  # the in-flight insert finally arrives
        self.assertEqual(local.pending_count(), 0)
        self.assertEqual(local.text(), x.text())
        self.assertEqual(local.text(), "c")


class EditorCursorTests(unittest.TestCase):
    def test_cursor_stays_with_text_when_remote_inserts_before_it(self):
        relay = Relay()
        alice, bob = Client("alice", relay), Client("bob", relay)
        alice.connect()
        bob.connect()
        editor = Editor(alice)
        editor.insert("world")
        self.assertEqual(editor.cursor, 5)
        bob.insert_text(0, "hello ")
        self.assertEqual(alice.text(), "hello world")
        self.assertEqual(editor.cursor, 11)   # still after "world"
        editor.insert("!")
        self.assertEqual(alice.text(), "hello world!")

    def test_cursor_survives_deletion_of_its_anchor(self):
        relay = Relay()
        alice, bob = Client("alice", relay), Client("bob", relay)
        alice.connect()
        bob.connect()
        editor = Editor(alice)
        editor.insert("abc")
        bob.delete(2)  # remove "c", the character the cursor was attached to
        self.assertEqual(editor.cursor, 2)
        editor.backspace()
        editor.backspace()
        self.assertEqual(alice.text(), "")
        self.assertEqual(editor.cursor, 0)


class RelayHardeningTests(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.database = os.path.join(self.temp_dir.name, "relay.sqlite3")
        self.server = RelayServer(("127.0.0.1", 0), self.database)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.port = self.server.server_address[1]
        self.clients = []

    def tearDown(self):
        for client in self.clients:
            client.disconnect()
        self.server.shutdown()
        self.server.server_close()
        self.server.store.close()
        self.temp_dir.cleanup()

    def client(self, name):
        client = NetworkClient(name, "127.0.0.1", self.port)
        client.connect()
        self.clients.append(client)
        return client

    def test_restarted_client_with_same_id_does_not_reuse_operation_ids(self):
        """Regression for the divergence bug: restart 'bob', type immediately."""
        first = self.client("bob")
        first.insert_text(0, "abc")
        self.assertTrue(wait_until(lambda: self.server.store.summary("default").get("bob") == 3))
        first.disconnect()
        restarted = self.client("bob")       # fresh process state, same replica ID
        restarted.insert_text(0, "XYZ")
        watcher = self.client("watcher")
        self.assertTrue(wait_until(lambda: watcher.text() == restarted.text()
                                   and len(watcher.text()) == 6))
        self.assertEqual(sorted(watcher.text()), sorted("abcXYZ"))
        self.assertEqual(list(restarted.errors), [])

    def test_relay_reports_conflicting_reuse_of_an_id(self):
        first = self.client("dup")
        first.insert(0, "a")
        self.assertTrue(wait_until(lambda: self.server.store.summary("default").get("dup") == 1))
        impostor = RGA("dup")                # offline writer that never synced
        forged = impostor.make_insert(0, "Z")
        raw = socket.create_connection(("127.0.0.1", self.port), timeout=3)
        stream = raw.makefile("rwb")
        stream.write(json.dumps({"type": "hello", "replica": "dup2", "summary": {}}).encode() + b"\n")
        stream.write(json.dumps({"type": "op", "operation": forged.to_dict()}).encode() + b"\n")
        stream.flush()
        seen = []
        while not any(m.get("code") == "id_conflict" for m in seen):
            seen.append(json.loads(stream.readline()))
        raw.close()
        self.assertEqual(first.text(), "a")  # the forged op was not broadcast

    def test_relay_survives_invalid_messages_and_keeps_serving(self):
        raw = socket.create_connection(("127.0.0.1", self.port), timeout=3)
        stream = raw.makefile("rwb")
        for message in (
            b"not json",
            b"[1,2,3]",
            json.dumps({"type": "op", "operation": {}}).encode(),          # before hello
            json.dumps({"type": "hello", "replica": "", "summary": {}}).encode(),
            json.dumps({"type": "hello", "replica": "ok", "summary": {}}).encode(),
            json.dumps({"type": "op", "operation": {"op_id": ["ok", "x"]}}).encode(),
            json.dumps({"type": "op", "operation": {
                "op_id": ["ok", 1], "kind": "insert", "anchor": "HEAD", "value": "toolong"}}).encode(),
            json.dumps({"type": "nonsense"}).encode(),
            json.dumps({"type": "op", "operation": {
                "op_id": ["ok", 1], "kind": "insert", "anchor": "HEAD", "value": "v",
                "lamport": 1}}).encode(),
        ):
            stream.write(message + b"\n")
        stream.flush()
        codes = []
        while "unknown_type" not in codes:
            message = json.loads(stream.readline())
            if message.get("type") == "error":
                codes.append(message["code"])
        raw.close()
        self.assertIn("hello_required", codes)
        self.assertIn("invalid_hello", codes)
        self.assertIn("invalid_operation", codes)
        self.assertTrue(wait_until(lambda: self.server.store.summary("default").get("ok") == 1))
        reader = self.client("reader")
        self.assertTrue(wait_until(lambda: reader.text() == "v"))

    def test_oversized_message_closes_only_that_connection(self):
        healthy = self.client("healthy")
        raw = socket.create_connection(("127.0.0.1", self.port), timeout=3)
        try:
            raw.sendall(b"x" * (MAX_LINE_BYTES + 10) + b"\n")
            raw.settimeout(3)
            data = b""
            while True:
                chunk = raw.recv(4096)
                if not chunk:
                    break
                data += chunk
        except OSError:
            data = b""
        finally:
            raw.close()
        healthy.insert(0, "k")
        other = self.client("other")
        self.assertTrue(wait_until(lambda: other.text() == "k"))

    def test_store_summary_handles_gaps(self):
        store = OperationStore(os.path.join(self.temp_dir.name, "gaps.sqlite3"))
        for counter in (1, 2, 4):
            store.put("room", Operation.from_dict({
                "op_id": ["g", counter], "kind": "insert", "anchor": HEAD,
                "value": "x", "lamport": counter}))
        self.assertEqual(store.summary("room"), {"g": 2})
        self.assertEqual([op.op_id.counter for op in store.missing("room", {"g": 2})], [4])
        store.close()


class CliRobustnessTests(unittest.TestCase):
    def test_bad_commands_print_errors_instead_of_crashing(self):
        client = NetworkClient("offline-cli", "127.0.0.1", 9)  # never connected
        output = io.StringIO()
        with redirect_stdout(output):
            for line in ("insert x hello", "delete 99", "insert 5 hi", "frobnicate",
                         "delete 0 -1", "reconnect"):
                self.assertFalse(handle_command(client, line))
            self.assertFalse(handle_command(client, "insert 0 hi"))
            self.assertFalse(handle_command(client, "delete 0 2"))
        self.assertEqual(client.text(), "")
        self.assertIn("error", output.getvalue())

    def test_cli_minimal_editor_commands(self):
        client = NetworkClient("editor-cli", "127.0.0.1", 9)  # offline is fine
        output = io.StringIO()
        with redirect_stdout(output):
            for line in ("type Hello", "left 5", "type >>", "right 99", "type !",
                         "move 2", "backspace 2", "view"):
                self.assertFalse(handle_command(client, line))
        self.assertEqual(client.text(), "Hello!")
        self.assertTrue(output.getvalue().rstrip().endswith("|Hello!"))


class StatementRequirementTests(unittest.TestCase):
    """Tests named after clauses of the project statement."""

    def test_shuffled_delayed_and_duplicated_schedules_converge(self):
        import demo
        operations = demo.generate_workload(seed=11)
        hashes = set()
        for index, schedule in enumerate((
                demo.schedule_in_order, demo.schedule_shuffled, demo.schedule_delayed,
                demo.schedule_duplicated, demo.schedule_all_three)):
            replica = RGA(f"r{index}")
            for operation in schedule(operations, random.Random(index)):
                replica.apply(operation)
            self.assertEqual(replica.pending_count(), 0)
            hashes.add(replica.document_hash())
        self.assertEqual(len(hashes), 1)

    def test_compaction_cascades_through_a_backspaced_run(self):
        replica = RGA("w")
        for operation in replica.make_inserts(0, "hello world"):
            replica.apply(operation)
        for _ in range(6):                  # backspace " world"
            replica.apply(replica.make_delete(len(replica) - 1))
        replica.apply(replica.make_delete(1))   # interior 'e': has a child
        summaries = {"w": replica.summary}
        self.assertEqual(replica.safe_compact(summaries, summaries), 6)
        self.assertEqual(replica.tombstone_count(), 1)
        self.assertEqual(replica.text(), "hllo")

    def test_demo_runs_end_to_end(self):
        import demo
        output = io.StringIO()
        with redirect_stdout(output):
            demo.main()
        text = output.getvalue()
        self.assertIn("['cXt', 'cXt', 'cXt']", text)
        self.assertIn("Converged: True", text)
        self.assertIn("-> converged: True", text)


if __name__ == "__main__":
    unittest.main()
