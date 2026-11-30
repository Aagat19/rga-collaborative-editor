# Real-Time Collaborative Text Editor (RGA CRDT)

[![tests](https://github.com/Aagat19/rga-collaborative-editor/actions/workflows/tests.yml/badge.svg)](https://github.com/Aagat19/rga-collaborative-editor/actions/workflows/tests.yml)

A collaborative text editor where several users edit the same document at the
same time, including **while offline**, and every copy is guaranteed to end up
identical, with **no locking and no central ordering of edits**. It is built from
scratch in standard-library Python on a **Replicated Growable Array (RGA)**
sequence CRDT, with a persistent **TCP relay backed by SQLite**.

## Key results

| | |
|---|---|
| Convergence | Identical SHA-256 document hashes on every replica under shuffled, delayed and duplicated delivery (randomised tests over hundreds of histories) |
| Offline editing | Clients keep editing while disconnected; reconnect uploads and downloads exactly the missing operations using version vectors |
| Performance | **~6 µs per keystroke** for sequential typing at 20,000 characters (was O(n log n) per keystroke: 4,000 chars went from **20.9 s → 0.04 s**) |
| Robustness | Relay validates every message, rejects operation-ID reuse, isolates slow clients with per-peer send queues, caps message size |
| Verification | 44 automated tests: CRDT unit tests, socket integration tests, and an independent-process test (relay + 3 client processes) |

## Project statement, clause by clause

| Requirement (from the project statement) | Where it is met | Evidence |
|---|---|---|
| Sequence CRDT such as RGA, unique character identifiers, insertions, deletion tombstones | `crdt_editor.py` (`RGA`, `Operation`) | `test_crdt_editor.py`; demo §1 |
| A minimal editor | `editor.py` (cursor-based, ID-anchored cursor), used by the client CLI: `type`, `backspace`, `left`, `right`, `move`, `view` | `test_cli_minimal_editor_commands`, cursor tests |
| A relay that persists and forwards operations between three clients | `network_relay.py` (TCP + SQLite) | `test_network_e2e.py`, `test_process_e2e.py` (3 OS processes) |
| Offline editing; exchange missing operations after reconnection using per-replica sequence summaries | client outbox + `hello`/`summary` version vectors; relay `missing()` | demo §3; `test_exact_offline_insert_content_and_hashes_on_all_clients` |
| Same operations in shuffled, delayed and duplicated orders → document hashes converge | `demo.py` schedules (shuffled / random latency + held-back ops / 1-4 copies / all three) | demo §2 (15 replicas, 1 hash); `test_shuffled_delayed_and_duplicated_schedules_converge` |
| Concurrent insertion and deletion at the same position | tombstones keep the anchor | demo §1 (`cat` → `cXt` on all three); `test_concurrent_insert_and_delete_same_position` |
| Report synchronization bytes and metadata growth | real socket byte counters; `metadata_bytes()` | demo §3 and §4 |
| State when tombstones may safely be removed | `RGA.safe_compact` | demo §5; compaction tests |
| Concepts: CRDTs, causality, SEC, anti-entropy, idempotency, tombstones | anchors + Lamport clocks (causality), version vectors (anti-entropy), duplicate detection (idempotency) | see *How it works* |

## Architecture

```mermaid
flowchart LR
    A["Alice<br/>RGA + outbox"] <-->|"NDJSON over TCP"| R
    B["Bob<br/>RGA + outbox"] <-->|"NDJSON over TCP"| R
    C["Carol<br/>RGA + outbox"] <-->|"NDJSON over TCP"| R
    R["Relay<br/>validate · store · forward<br/>answer 'what am I missing?'"] --- D[("SQLite<br/>append-only op log")]
```

* **Clients own the document.** Each one holds a full RGA replica and applies its own
  edits instantly (no round-trip), then sends them to the relay.
* **The relay never interprets text.** It stores each operation once, forwards new ones
  to the other clients in the room, and on reconnect sends exactly the operations a
  client's version vector says it lacks.

## Quick start

Requires Python 3.10+. No third-party packages.

```text
python -m unittest -v          # 44 tests
python demo.py                 # every requirement of the statement, with printed evidence
python benchmark.py            # performance numbers
```

Run the real distributed system (4 terminals):

```text
python network_relay.py --port 8765 --database relay.sqlite3
python network_client.py alice
python network_client.py bob
python network_client.py carol
```

Client commands. Editor (cursor shown as `|`): `type TEXT`, `backspace [N]`, `left [N]`,
`right [N]`, `move POS`, `view`. By index: `insert INDEX TEXT`, `delete INDEX [COUNT]`.
Other: `show`, `status`, `disconnect`, `reconnect`, `help`, `quit`. Options: `--room NAME`, `--host`, `--port`,
`--replica-id ID`.

Each client process gets a unique replica ID such as `alice-3f9a1c` (name plus a random
per-session suffix), so restarting a client or opening the same name twice can never
reuse operation IDs.

### Offline editing walkthrough

```text
alice> insert 0 Hello!
bob>   disconnect
bob>   insert 0 OFFLINE
bob>   show          -> OFFLINEHello! <hash> offline
bob>   reconnect
bob>   show          -> OFFLINEHello! <hash> connected   (same hash on alice and carol)
```

## How it works

**Unique IDs.** Every character is a node with ID `(replica, counter)`. Counters only
increase, so IDs never repeat.

**Insert = "put this character after that one".** An insert names an *anchor*
(the character it was typed after, or `HEAD`). Typing `"abc"` creates a chain:
`a` after the anchor, `b` after `a`, `c` after `b`, so text never interleaves.

**Concurrent inserts after the same anchor** are ordered by descending
`(lamport, replica, counter)`. The order is total, so every replica orders them the
same way no matter what order the operations arrived in.

**Delete = tombstone.** A deleted node stays in the structure (marked deleted)
because other operations may still use it as an anchor.

**Out-of-order delivery.** An operation whose anchor/target has not arrived waits
in a pending buffer, indexed by the missing node, and is applied the moment that
node arrives.

**Duplicates** are detected with the version vector (contiguous counter prefix plus a
small gap set per replica) and ignored. Applying an operation twice is a no-op.

**Incremental order.** Document order is kept in two lists (all nodes / visible
nodes). A new node is placed by starting after its anchor and skipping siblings
(with their subtrees) that sort before it. This gives exactly the same order as the
textbook tree walk; a randomised test checks it against `RGA.reference_order()`.

**Cursor stability.** `editor.py` stores the cursor as the ID of the character on its
left, so remote edits before the cursor do not make it jump.

**Safe tombstone compaction.** A tombstone is removed only when (1) every relevant
replica has acknowledged every delete of it, (2) this replica has received
everything any replica has reported, so no insert anchored on it can still be in
flight, and (3) nothing is anchored on it and nothing pending references it.
Compaction frees both the node and its operations, and cascades: removing a leaf can make
its deleted parent a leaf, so a backspaced run is reclaimed completely. A deleted character
that still has a typed character anchored on it is kept, because it decides where that
child goes relative to concurrent inserts. A late duplicate is still
recognised through the version vector, and a late concurrent delete of a compacted
node is a no-op.

## Demo output (`python demo.py`, abridged)

```text
1. Concurrent insertion and deletion at the same position
start: 'cat'   bob offline inserts 'X' at 1: 'cXat'   carol offline deletes position 1: 'ct'
after reconnect: ['cXt', 'cXt', 'cXt']   converged: True

2. The same operations in shuffled, delayed and duplicated orders
workload: 238 operations (192 inserts, 46 deletes) from 3 concurrent replicas
in creation order                     238 deliveries  a6cb7f4d2ae264bd...
shuffled                              238             a6cb7f4d2ae264bd...
delayed (random latency + held-back)  238             a6cb7f4d2ae264bd...
duplicated (each op 1-4 times)        618             a6cb7f4d2ae264bd...
shuffled + delayed + duplicated       632             a6cb7f4d2ae264bd...
15 replicas, 5 schedules -> 1 distinct hash(es). Converged: True

3. Offline editing + anti-entropy over TCP; synchronization bytes for bob's reconnect
bob -> relay: 1952 B   relay -> bob: 3864 B   whole operation log: 12626 B (114 ops)

4. Metadata growth                       visible  nodes  tombstones  metadata B
after typing 1000 chars                    1000   1000           0      162340
after backspacing the last 300              700   1000         300      194141
after deleting 200 scattered                500   1000         500      215306
after safe compaction (301 removed)         500    699         199      134332
```

## Edge cases handled

| Situation | What happens |
|---|---|
| Same operation delivered twice | Recognised via version vector; ignored |
| Insert arrives before its anchor | Held in pending buffer; applied when anchor arrives |
| Delete arrives before the insert it deletes | Held in pending buffer; applied after the insert |
| Two users insert at the same spot | Deterministic order by `(lamport, replica, counter)` |
| One user deletes a char while another types after it | Tombstone keeps the anchor; new text appears where the char was |
| Two users delete the same char | Both deletes apply; the result is still "deleted" |
| Client goes offline | Edits apply locally and queue in the outbox; uploaded on reconnect |
| Client restarts with the same name | Unique session ID; client also skips counters the relay already holds |
| Two writers really reuse one ID | Relay detects different content for the same ID and replies `id_conflict` |
| Relay restarts | Operations persist in SQLite; clients resync with version vectors |
| Malformed / oversized / unknown messages | Validated; error reply; connection keeps working (oversized lines close only that connection) |
| A slow client | Per-peer send queue; never blocks others; dropped if it overflows and later resyncs |

## Protocol (newline-delimited JSON)

```text
C->R {"type":"hello","replica":R,"room":ROOM,"summary":{...}}
R->C {"type":"ready","summary":{...},"stored_bytes":N}
R->C {"type":"op","operation":{...}}   ... backlog ...
R->C {"type":"synced"}
C->R {"type":"op","operation":{...}}
C->R {"type":"summary","summary":{...}}           anti-entropy request
R->C {"type":"error","code":"id_conflict|invalid_operation|...","detail":...}
```

## Project layout

| File | Purpose |
|---|---|
| `crdt_editor.py` | `Operation`, `RGA` (ordering, pending buffer, version vector, compaction), in-memory `Relay`/`Client` |
| `editor.py` | Cursor-based editor façade (ID-anchored cursor) |
| `network_relay.py` | Threaded TCP relay, validation, per-peer send queues, SQLite `OperationStore` |
| `network_client.py` | TCP client with offline outbox, handshake, anti-entropy, CLI |
| `demo.py` | Requirement-by-requirement demonstration (in-memory and real TCP relay) |
| `benchmark.py` | Performance measurements |
| `test_*.py` | CRDT, hardening, socket-level and process-level tests |

## Benchmarks

`python benchmark.py` (Windows laptop, Python 3.14):

| N | append (typing at end) | random positions | remote apply, shuffled |
|---|---|---|---|
| 1,000 | 0.006 s | 0.02 s | 0.01 s |
| 5,000 | 0.03 s | 0.46 s | 0.23 s |
| 20,000 | 0.12 s | 13.6 s | 6.8 s |

Sequential typing (the common case) is effectively constant time per keystroke.
Random-position edits still cost O(n) per operation (C-level list search and
insert); a chunked list or B-tree index would make this O(log n).

## Limitations and future work

* No authentication or TLS. Operation authorship is not cryptographically verified
  (signed operations would fix this).
* One JSON message per character (~90 bytes). Run-length encoding of typed runs would
  cut this substantially.
* The relay log is append-only. Snapshots at a causally stable point would let new
  clients load quickly instead of replaying all history.
* The client keeps its state in memory; edits made offline are lost if the client
  process crashes before reconnecting (local persistence would fix this).
* CLI front end only; a browser UI over WebSockets is the natural next step.
