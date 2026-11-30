"""Demonstration of every requirement in the project statement.

    python demo.py

Sections
  1. Concurrent insertion and deletion at the same position (minimal editor, 3 clients)
  2. Same operations in shuffled, delayed and duplicated orders -> document hashes
  3. Offline editing + anti-entropy with per-replica sequence summaries over the
     real TCP relay (SQLite), with synchronization bytes
  4. Metadata growth (nodes, tombstones, bytes) as a document is edited
  5. When tombstones may safely be removed

Everything runs locally in a few seconds. The TCP section uses a temporary
database and an ephemeral port; it never touches relay.sqlite3.
"""

from __future__ import annotations

import heapq
import os
import random
import tempfile
import threading
import time
from typing import Callable, Dict, List

from crdt_editor import Client, Operation, Relay, RGA, synchronization_report
from editor import Editor


def heading(title: str) -> None:
    print()
    print("=" * 78)
    print(title)
    print("=" * 78)


def short(digest: str) -> str:
    return digest[:16] + "..."


# --------------------------------------------------------------------------- 1
def concurrent_insert_and_delete() -> None:
    heading("1. Concurrent insertion and deletion at the same position")
    relay = Relay()
    alice, bob, carol = (Client(name, relay) for name in ("alice", "bob", "carol"))
    for client in (alice, bob, carol):
        client.connect()
    Editor(alice).insert("cat")
    print(f"start (all three clients):            {alice.text()!r}")

    bob.disconnect()
    carol.disconnect()
    bob_editor = Editor(bob)
    bob_editor.move(1)                     # cursor between 'c' and 'a'
    bob_editor.insert("X")                 # bob inserts at position 1
    carol.delete(1)                        # carol deletes position 1 ('a')
    print(f"bob offline inserts 'X' at 1:          {bob.text()!r}")
    print(f"carol offline deletes position 1:      {carol.text()!r}")

    carol.connect()                        # reconnect in either order
    bob.connect()
    for client in (alice, bob, carol):
        relay.sync(client)
    report = synchronization_report(relay, [alice, bob, carol])
    print(f"after reconnect:                       "
          f"{[c.text() for c in (alice, bob, carol)]}")
    print(f"converged: {report['converged']}   hash: {short(report['document_hashes'][0])}")
    print("'a' became a tombstone; bob's X is anchored on it, so X lands where 'a' was.")


# --------------------------------------------------------------------------- 2
def generate_workload(seed: int = 2026) -> List[Operation]:
    """Three replicas edit concurrently (with partial syncing) -> one op set."""
    rng = random.Random(seed)
    replicas = [RGA(name) for name in ("alice", "bob", "carol")]
    history: List[Operation] = []
    for _ in range(150):
        source = rng.choice(replicas)
        if len(source) > 3 and rng.random() < 0.3:
            operations = [source.make_delete(rng.randrange(len(source)))]
        else:
            operations = source.make_inserts(rng.randrange(len(source) + 1),
                                             rng.choice(["a", "bc", "xyz", "Q"]))
        for operation in operations:
            source.apply(operation)
            history.append(operation)
        if rng.random() < 0.3:             # occasional partial gossip
            target = rng.choice(replicas)
            for operation in rng.sample(history, k=min(8, len(history))):
                target.apply(operation)
    return history


def schedule_in_order(ops: List[Operation], rng: random.Random) -> List[Operation]:
    return list(ops)


def schedule_shuffled(ops: List[Operation], rng: random.Random) -> List[Operation]:
    result = list(ops)
    rng.shuffle(result)
    return result


def schedule_delayed(ops: List[Operation], rng: random.Random) -> List[Operation]:
    """Each op is sent in order but suffers a random network latency (0-40 ticks);
    a quarter of them are held back for a long time (as if a link was down)."""
    queue = []
    for send_time, operation in enumerate(ops):
        latency = rng.randint(0, 40)
        if rng.random() < 0.25:
            latency += 10_000
        heapq.heappush(queue, (send_time + latency, send_time, operation))
    return [heapq.heappop(queue)[2] for _ in range(len(queue))]


def schedule_duplicated(ops: List[Operation], rng: random.Random) -> List[Operation]:
    """Every op is delivered 1-4 times (retransmissions), copies in order."""
    result: List[Operation] = []
    for operation in ops:
        result.extend([operation] * rng.randint(1, 4))
    return result


def schedule_all_three(ops: List[Operation], rng: random.Random) -> List[Operation]:
    return schedule_shuffled(schedule_delayed(schedule_duplicated(ops, rng), rng), rng)


def adversarial_delivery() -> None:
    heading("2. The same operations in shuffled, delayed and duplicated orders")
    operations = generate_workload()
    inserts = sum(op.kind == "insert" for op in operations)
    print(f"workload: {len(operations)} operations ({inserts} inserts, "
          f"{len(operations) - inserts} deletes) from 3 concurrent replicas")
    schedules: Dict[str, Callable] = {
        "in creation order": schedule_in_order,
        "shuffled": schedule_shuffled,
        "delayed (random latency + held-back ops)": schedule_delayed,
        "duplicated (each op 1-4 times)": schedule_duplicated,
        "shuffled + delayed + duplicated": schedule_all_three,
    }
    print(f"\n{'delivery schedule':<42}{'deliveries':>10}  {'pending':>7}  document hash")
    hashes = set()
    for index, (name, schedule) in enumerate(schedules.items()):
        for trial in range(3):  # three independent replicas per schedule
            delivered = schedule(operations, random.Random(index * 100 + trial))
            replica = RGA(f"observer-{index}-{trial}")
            for operation in delivered:
                replica.apply(operation)
            hashes.add(replica.document_hash())
        print(f"{name:<42}{len(delivered):>10}  {replica.pending_count():>7}  "
              f"{short(replica.document_hash())}")
    print(f"\n15 replicas, 5 schedules -> {len(hashes)} distinct hash(es). "
          f"Converged: {len(hashes) == 1}")


# --------------------------------------------------------------------------- 3
def tcp_offline_and_sync_bytes() -> None:
    heading("3. Offline editing + anti-entropy over the TCP relay; synchronization bytes")
    from network_client import NetworkClient
    from network_relay import RelayServer

    with tempfile.TemporaryDirectory() as directory:
        server = RelayServer(("127.0.0.1", 0), os.path.join(directory, "demo.sqlite3"))
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        port = server.server_address[1]
        clients = [NetworkClient(name, "127.0.0.1", port) for name in ("alice", "bob", "carol")]
        try:
            for client in clients:
                client.connect()
            alice, bob, carol = clients

            def wait_converged(group=clients) -> bool:
                for _ in range(200):
                    if len({c.document_hash() for c in group}) == 1 and all(
                            c.crdt.pending_count() == 0 for c in group):
                        return True
                    time.sleep(0.02)
                return False

            alice.insert_text(0, "Conflict-free replicated data types let replicas edit independently. ")
            wait_converged()
            bob.disconnect()
            Editor(bob).insert("[bob, offline] ")
            Editor(carol).insert("[carol, online] ")
            alice.insert_text(len(alice.crdt), "They converge.")
            wait_converged([alice, carol])
            print(f"bob while offline:  {bob.text()!r}")
            print(f"alice/carol:        {alice.text()!r}")
            print(f"bob's summary:   {bob.crdt.summary}")
            print(f"relay's summary: {server.store.summary('default')}")

            bob.sent_bytes = bob.received_bytes = 0
            bob.connect()
            bob.sync()
            converged = wait_converged()
            print(f"\nafter bob reconnects: {[c.text() == alice.text() for c in clients]} "
                  f"-> converged: {converged}")
            print(f"final text: {alice.text()!r}")
            print(f"hashes: {[short(c.document_hash()) for c in clients]}")

            total_ops = sum(server.store.summary("default").values())
            log_bytes = server.store.bytes("default")
            print("\nSynchronization bytes for bob's reconnect (real socket traffic):")
            print(f"  bob -> relay: {bob.sent_bytes:>6} B  (hello + summary + his offline ops)")
            print(f"  relay -> bob: {bob.received_bytes:>6} B  (ready + only the ops he was missing + synced)")
            print(f"  for comparison, the whole operation log is {log_bytes} B "
                  f"({total_ops} ops, {log_bytes / total_ops:.0f} B/op)")
            print(f"  version vectors make the reconnect cost proportional to what was missed, "
                  f"not to document size")
        finally:
            for client in clients:
                client.disconnect()
            server.shutdown()
            server.server_close()
            server.store.close()


# --------------------------------------------------------------------------- 4
def metadata_growth() -> None:
    heading("4. Metadata growth")
    replica = RGA("writer")
    rng = random.Random(7)
    print(f"{'stage':<37}{'visible':>8}{'nodes':>7}{'tombst.':>8}{'metadata B':>12}{'B/visible ch':>14}")

    def row(stage: str) -> None:
        visible = len(replica)
        size = replica.metadata_bytes()
        per = f"{size / visible:.0f}" if visible else "-"
        print(f"{stage:<37}{visible:>8}{len(replica.nodes):>7}{replica.tombstone_count():>8}"
              f"{size:>12}{per:>14}")

    row("empty")
    for target in (100, 500, 1000):
        while len(replica) < target:
            replica.apply(replica.make_insert(len(replica), "x"))
        row(f"after typing {target} chars")
    for _ in range(300):                   # backspace the last 300 characters
        replica.apply(replica.make_delete(len(replica) - 1))
    row("after backspacing the last 300")
    for _ in range(200):                   # delete 200 scattered characters
        replica.apply(replica.make_delete(rng.randrange(len(replica))))
    row("after deleting 200 scattered")
    summaries = {"writer": replica.summary}
    removed = replica.safe_compact(summaries, summaries)
    row(f"after safe compaction ({removed} removed)")
    print("Deletes never shrink metadata by themselves: they add a delete op and keep the\n"
          "node as a tombstone. Compaction removed every backspaced character (a deleted\n"
          "suffix is a chain of leaves, removed from the end backwards), but the scattered\n"
          "tombstones stay: each still has the next typed character anchored on it, and\n"
          "removing it could misplace a concurrent insert.")


# --------------------------------------------------------------------------- 5
def tombstone_rule() -> None:
    heading("5. When may a tombstone be removed?")
    a, b, c = RGA("a"), RGA("b"), RGA("c")
    insert = a.make_insert(0, "x")
    for replica in (a, b, c):
        replica.apply(insert)
    delete = a.make_delete(0)
    a.apply(delete)
    b.apply(delete)                        # c has NOT seen the delete yet
    summaries = {r.replica_id: r.summary for r in (a, b, c)}
    print(f"c has not acknowledged the delete -> removed: {a.safe_compact(summaries, summaries)}")
    try:
        a.safe_compact({"a": a.summary, "b": b.summary}, {"a", "b", "c"})
    except ValueError as error:
        print(f"c's summary omitted                -> rejected: {error}")
    c.apply(delete)
    summaries = {r.replica_id: r.summary for r in (a, b, c)}
    print(f"all replicas acknowledged          -> removed: {a.safe_compact(summaries, summaries)}")
    print("""
Rule: a tombstone may be removed only when
  1. a summary is supplied for EVERY relevant replica (an offline one blocks removal),
  2. every delete of it is covered by the minimum of all summaries (all replicas saw it),
  3. this replica's own summary is >= the maximum of all summaries (no insert anchored
     on it can still be in flight),
  4. no node is anchored on it and no pending operation references it.""")


def main() -> None:
    concurrent_insert_and_delete()
    adversarial_delivery()
    tcp_offline_and_sync_bytes()
    metadata_growth()
    tombstone_rule()


if __name__ == "__main__":
    main()
