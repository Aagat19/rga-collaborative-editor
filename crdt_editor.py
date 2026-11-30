"""A small, dependency-free collaborative text editor based on an RGA sequence CRDT.

Core ideas
----------
* Every inserted character is a node with a globally unique ID ``(replica, counter)``.
* An insert names an *anchor*: the node it was typed after (or ``HEAD``).
* Siblings sharing an anchor are ordered by descending ``(lamport, replica, counter)``.
* Deletes never remove a node; they set a tombstone flag.
* Duplicate operations are ignored; operations whose dependency (anchor or delete
  target) has not arrived yet wait in a pending buffer.

Performance
-----------
The document order is maintained *incrementally* in ``_order`` (all nodes, including
tombstones) and ``_visible`` (visible nodes only). Integrating one operation costs a
couple of C-level list operations instead of re-walking and re-sorting the whole tree.
The resulting order is identical to a pre-order walk of the anchor tree with siblings
sorted by the key above; ``reference_order()`` keeps that slow definition for tests.
"""

from __future__ import annotations

from dataclasses import dataclass, field
import hashlib
import json
import random
from typing import Dict, Iterable, List, Mapping, Optional, Set, Tuple, Union

HEAD = "HEAD"
NodeId = Tuple[str, int]
Anchor = Union[NodeId, str]

MAX_REPLICA_ID_LENGTH = 128


def node_key(node_id: NodeId) -> Tuple[str, int]:
    return node_id


@dataclass(frozen=True, order=True)
class Version:
    replica: str
    counter: int

    def as_tuple(self) -> NodeId:
        return self.replica, self.counter


def _parse_node_id(raw: object, field_name: str) -> NodeId:
    if (
        not isinstance(raw, (list, tuple)) or len(raw) != 2
        or not isinstance(raw[0], str) or not raw[0]
        or len(raw[0]) > MAX_REPLICA_ID_LENGTH
        or isinstance(raw[1], bool) or not isinstance(raw[1], int) or raw[1] < 1
    ):
        raise ValueError(f"{field_name} must be [replica, positive counter]")
    return raw[0], raw[1]


@dataclass(frozen=True)
class Operation:
    """An immutable operation. `op_id` is also the inserted node ID for inserts.

    ``deps`` is accepted for backwards compatibility with old stored operations but
    is no longer produced: RGA only needs the single anchor/target dependency, and
    shipping a whole version vector with every keystroke wasted bandwidth.
    """

    op_id: Version
    kind: str
    anchor: Optional[Anchor] = None
    value: Optional[str] = None
    target: Optional[NodeId] = None
    deps: Dict[str, int] = field(default_factory=dict)
    lamport: int = 0

    def __post_init__(self) -> None:
        if self.kind not in {"insert", "delete"}:
            raise ValueError(f"unsupported operation kind: {self.kind}")
        if self.kind == "insert" and (self.anchor is None or self.value is None):
            raise ValueError("insert operations require anchor and value")
        if self.kind == "delete" and self.target is None:
            raise ValueError("delete operations require target")
        if self.value is not None and (not isinstance(self.value, str) or len(self.value) != 1):
            raise ValueError("an insert operation must contain one character")

    @property
    def id(self) -> NodeId:
        return self.op_id.as_tuple()

    def content_key(self) -> tuple:
        """Fields that define what the operation *does* (used for ID-conflict checks)."""
        return (self.kind, self.anchor, self.value, self.target, self.lamport)

    def to_dict(self) -> dict:
        data = {
            "op_id": [self.op_id.replica, self.op_id.counter],
            "kind": self.kind,
            "anchor": (
                list(self.anchor) if isinstance(self.anchor, tuple) else self.anchor
            ) if self.anchor else None,
            "value": self.value,
            "target": list(self.target) if self.target else None,
            "lamport": self.lamport,
        }
        if self.deps:
            data["deps"] = dict(sorted(self.deps.items()))
        return data

    def to_bytes(self) -> bytes:
        return json.dumps(self.to_dict(), sort_keys=True, separators=(",", ":")).encode()

    @classmethod
    def from_dict(cls, data: object) -> "Operation":
        """Decode and *validate* an operation received from storage or the network.

        Any malformed input raises ``ValueError`` (never KeyError/TypeError), so
        callers can reject a bad message without crashing.
        """
        if not isinstance(data, dict):
            raise ValueError("operation must be a JSON object")
        replica, counter = _parse_node_id(data.get("op_id"), "op_id")
        kind = data.get("kind")
        anchor_raw = data.get("anchor")
        anchor: Optional[Anchor] = None
        if anchor_raw == HEAD:
            anchor = HEAD
        elif anchor_raw is not None:
            anchor = _parse_node_id(anchor_raw, "anchor")
        target_raw = data.get("target")
        target = _parse_node_id(target_raw, "target") if target_raw is not None else None
        lamport = data.get("lamport", 0)
        if isinstance(lamport, bool) or not isinstance(lamport, int) or lamport < 0:
            raise ValueError("lamport must be a non-negative integer")
        deps_raw = data.get("deps") or {}
        if not isinstance(deps_raw, dict):
            raise ValueError("deps must be an object")
        try:
            deps = {str(key): int(value) for key, value in deps_raw.items()}
        except (TypeError, ValueError) as error:
            raise ValueError("deps values must be integers") from error
        return cls(
            op_id=Version(replica, counter),
            kind=kind,  # validated in __post_init__
            anchor=anchor,
            value=data.get("value"),
            target=target,
            deps=deps,
            lamport=lamport,
        )


class RGA:
    """Replicated Growable Array with deterministic sibling ordering and tombstones."""

    def __init__(self, replica_id: str) -> None:
        self.replica_id = replica_id
        self._counter = 0
        self._lamport = 0
        # node_id -> (anchor, value, deleted, lamport)
        self.nodes: Dict[NodeId, Tuple[Anchor, str, bool, int]] = {}
        self._depth: Dict[NodeId, int] = {}
        self._children_by_parent: Dict[Anchor, List[NodeId]] = {}
        self._order: List[NodeId] = []      # every node, in document order
        self._visible: List[NodeId] = []    # non-deleted nodes, in document order
        # Where the last insert landed. Typing usually continues right there, so
        # checking the hint first avoids a linear list search per keystroke.
        self._order_hint = -1
        self._visible_hint = -1
        self.operations: Dict[NodeId, Operation] = {}
        self._pending: Dict[NodeId, Operation] = {}
        self._waiting: Dict[NodeId, List[NodeId]] = {}  # missing node -> pending op ids
        self._contiguous: Dict[str, int] = {}           # version vector
        self._gaps: Dict[str, Set[int]] = {}            # seen counters above the prefix
        self._deletes_by_target: Dict[NodeId, List[Operation]] = {}

    # ------------------------------------------------------------------ versions
    @property
    def summary(self) -> Dict[str, int]:
        """Return the contiguous version-vector prefix known for every replica."""
        return dict(self._contiguous)

    def is_known(self, op_id: NodeId) -> bool:
        """True if the operation was applied here (even if later compacted away)."""
        replica, counter = op_id
        return counter <= self._contiguous.get(replica, 0) or counter in self._gaps.get(replica, ())

    def _mark_seen(self, op_id: NodeId) -> None:
        replica, counter = op_id
        prefix = self._contiguous.get(replica, 0)
        if counter <= prefix:
            return
        if counter != prefix + 1:
            self._gaps.setdefault(replica, set()).add(counter)
            return
        prefix = counter
        gaps = self._gaps.get(replica)
        while gaps and prefix + 1 in gaps:
            prefix += 1
            gaps.remove(prefix)
        if gaps is not None and not gaps:
            del self._gaps[replica]
        self._contiguous[replica] = prefix

    def advance_counter(self, at_least: int) -> None:
        """Never reuse a counter the relay already holds for this replica ID."""
        self._counter = max(self._counter, at_least)

    def _next_version(self) -> Version:
        self._counter += 1
        return Version(self.replica_id, self._counter)

    def _new_operation(self, kind: str, **kwargs: object) -> Operation:
        self._lamport += 1
        return Operation(self._next_version(), kind, lamport=self._lamport, **kwargs)

    # -------------------------------------------------------- local operations
    def make_insert(self, index: int, value: str) -> Operation:
        if len(value) != 1:
            raise ValueError("make_insert accepts exactly one character")
        if index < 0 or index > len(self._visible):
            raise IndexError("insert index out of range")
        anchor: Anchor = HEAD if index == 0 else self._visible[index - 1]
        return self._new_operation("insert", anchor=anchor, value=value)

    def make_inserts(self, index: int, text: str) -> List[Operation]:
        """Create a contiguous run whose anchors preserve the input order."""
        if index < 0 or index > len(self._visible):
            raise IndexError("insert index out of range")
        operations: List[Operation] = []
        anchor: Anchor = HEAD if index == 0 else self._visible[index - 1]
        for character in text:
            operation = self._new_operation("insert", anchor=anchor, value=character)
            operations.append(operation)
            anchor = operation.id
        return operations

    def make_delete(self, index: int) -> Operation:
        if index < 0 or index >= len(self._visible):
            raise IndexError("delete index out of range")
        return self._new_operation("delete", target=self._visible[index])

    # ------------------------------------------------------- applying operations
    def _missing_dependency(self, operation: Operation) -> Optional[NodeId]:
        if operation.kind == "insert":
            if operation.anchor == HEAD or operation.anchor in self.nodes:
                return None
            return operation.anchor  # type: ignore[return-value]
        target = operation.target
        assert target is not None
        if target in self.nodes or self.is_known(target):
            # A known-but-absent target was compacted: the delete is a no-op.
            return None
        return target

    def apply(self, operation: Operation) -> bool:
        """Apply once; return False for an already-known operation."""
        op_id = operation.id
        if self.is_known(op_id) or op_id in self._pending:
            return False
        missing = self._missing_dependency(operation)
        if missing is not None:
            self._pending[op_id] = operation
            self._waiting.setdefault(missing, []).append(op_id)
            return True
        ready = [operation]
        while ready:
            current = ready.pop()
            self._apply_ready(current)
            if current.kind == "insert":
                for waiting_id in self._waiting.pop(current.id, []):
                    waiting = self._pending.pop(waiting_id, None)
                    if waiting is not None:
                        ready.append(waiting)
        return True

    def _sort_key(self, node_id: NodeId) -> Tuple[int, str, int]:
        return self.nodes[node_id][3], node_id[0], node_id[1]

    def _apply_ready(self, operation: Operation) -> None:
        op_id = operation.id
        self.operations[op_id] = operation
        self._mark_seen(op_id)
        self._lamport = max(self._lamport, operation.lamport)
        if operation.op_id.replica == self.replica_id:
            self._counter = max(self._counter, operation.op_id.counter)
        if operation.kind == "insert":
            self._integrate_insert(operation)
            return
        target = operation.target
        assert target is not None
        if target not in self.nodes:  # compacted tombstone: nothing left to delete
            return
        anchor, value, deleted, lamport = self.nodes[target]
        self.nodes[target] = (anchor, value, True, lamport)
        self._deletes_by_target.setdefault(target, []).append(operation)
        if not deleted:
            self._visible.remove(target)

    def _integrate_insert(self, operation: Operation) -> None:
        """Place a new node exactly where the tree walk would put it.

        Start right after the anchor and skip every sibling (with its whole
        subtree) whose key is larger than the new node's key. Depth tells us when
        we are inside a skipped subtree (deeper) or have left the anchor's
        subtree entirely (shallower).
        """
        op_id = operation.id
        anchor = operation.anchor
        assert anchor is not None and operation.value is not None
        if anchor == HEAD:
            position, depth = 0, 1
        else:
            position = self._find(self._order, anchor, self._order_hint) + 1  # type: ignore[arg-type]
            depth = self._depth[anchor] + 1  # type: ignore[index]
        self.nodes[op_id] = (anchor, operation.value, False, operation.lamport)
        self._depth[op_id] = depth
        self._children_by_parent.setdefault(anchor, []).append(op_id)
        new_key = self._sort_key(op_id)
        order = self._order
        while position < len(order):
            other = order[position]
            other_depth = self._depth[other]
            if other_depth < depth:
                break  # left the anchor's subtree
            if other_depth == depth and self._sort_key(other) < new_key:
                break  # first sibling that sorts after us
            position += 1
        order.insert(position, op_id)
        # Visible position = position of the closest visible node to the left + 1.
        scan = position - 1
        while scan >= 0 and self.nodes[order[scan]][2]:
            scan -= 1
        visible_position = 0 if scan < 0 else self._find(
            self._visible, order[scan], self._visible_hint) + 1
        self._visible.insert(visible_position, op_id)
        self._order_hint, self._visible_hint = position, visible_position

    @staticmethod
    def _find(items: List[NodeId], node_id: NodeId, hint: int) -> int:
        if 0 <= hint < len(items) and items[hint] == node_id:
            return hint
        return items.index(node_id)

    # ------------------------------------------------------------------- reading
    def all_ids(self) -> List[NodeId]:
        return list(self._order)

    def visible_ids(self) -> List[NodeId]:
        return list(self._visible)

    def __len__(self) -> int:
        return len(self._visible)

    def text(self) -> str:
        nodes = self.nodes
        return "".join(nodes[node_id][1] for node_id in self._visible)

    def document_hash(self) -> str:
        return hashlib.sha256(self.text().encode("utf-8")).hexdigest()

    def position_after(self, anchor: Anchor) -> int:
        """Visible index just after ``anchor`` (used to keep cursors stable).

        If ``anchor`` was deleted, the cursor falls back to the nearest visible
        character on its left. If it was compacted away, returns 0.
        """
        if anchor == HEAD or anchor not in self.nodes:
            return 0
        scan = self._order.index(anchor)  # type: ignore[arg-type]
        while scan >= 0 and self.nodes[self._order[scan]][2]:
            scan -= 1
        return 0 if scan < 0 else self._visible.index(self._order[scan]) + 1

    def reference_order(self) -> List[NodeId]:
        """Slow, obviously-correct definition of the order (pre-order tree walk)."""
        def children(anchor: Anchor) -> List[NodeId]:
            return sorted(self._children_by_parent.get(anchor, []),
                          key=self._sort_key, reverse=True)
        output: List[NodeId] = []
        stack = list(reversed(children(HEAD)))
        while stack:
            node_id = stack.pop()
            output.append(node_id)
            stack.extend(reversed(children(node_id)))
        return output

    def pending_count(self) -> int:
        return len(self._pending)

    def tombstone_count(self) -> int:
        return sum(1 for _, _, deleted, _ in self.nodes.values() if deleted)

    def metadata_bytes(self) -> int:
        """Serialized estimate of node metadata plus retained operation log."""
        node_bytes = sum(len(json.dumps({
            "id": list(node_id),
            "node": [list(parent) if isinstance(parent, tuple) else parent, value, deleted, lamport],
        }, separators=(",", ":")).encode())
            for node_id, (parent, value, deleted, lamport) in self.nodes.items())
        log_bytes = sum(len(operation.to_bytes()) for operation in self.operations.values())
        return node_bytes + log_bytes

    # ---------------------------------------------------------------- compaction
    @staticmethod
    def minimum_summary(summaries: Iterable[Dict[str, int]]) -> Dict[str, int]:
        vectors = list(summaries)
        if not vectors:
            return {}
        replicas = set().union(*(vector.keys() for vector in vectors))
        return {
            replica: min(vector.get(replica, 0) for vector in vectors)
            for replica in replicas
        }

    @staticmethod
    def maximum_summary(summaries: Iterable[Dict[str, int]]) -> Dict[str, int]:
        result: Dict[str, int] = {}
        for vector in summaries:
            for replica, counter in vector.items():
                result[replica] = max(result.get(replica, 0), counter)
        return result

    def safe_compact(
        self,
        replica_summaries: Mapping[str, Dict[str, int]],
        relevant_replicas: Iterable[str],
    ) -> int:
        """Remove tombstones that can never be referenced again.

        Callers must label and provide one summary per relevant replica. A
        permanently offline replica must remain in this collection, otherwise its
        missing acknowledgement cannot be represented and compaction is rejected.

        A tombstone is removed only when:
        1. every relevant replica's summary covers every delete of that node
           (so nobody will ever *newly* anchor on it — anchors are always visible);
        2. this replica has itself received everything any replica reported
           (so an insert another replica made *before* seeing the delete cannot
           still be in flight towards us);
        3. no node is anchored on it and no pending operation references it.
        """
        required = set(relevant_replicas)
        missing = required.difference(replica_summaries)
        if not required or missing:
            raise ValueError(
                "safe_compact requires a summary for every relevant replica"
            )
        summaries = [replica_summaries[replica] for replica in required]
        stable = self.minimum_summary(summaries)
        everything_reported = self.maximum_summary(summaries)
        local = self.summary
        if any(local.get(replica, 0) < counter
               for replica, counter in everything_reported.items()):
            return 0  # something may still be in flight to us; be conservative
        pending_refs: Set[Anchor] = set(self._waiting)
        eligible: Set[NodeId] = {
            node_id for node_id, deletes in self._deletes_by_target.items()
            if node_id not in pending_refs
            and all(stable.get(op.op_id.replica, 0) >= op.op_id.counter for op in deletes)
        }
        # Only leaves can go: a tombstone with children still decides where its
        # children sit relative to concurrent siblings. Removing a leaf can turn
        # its (eligible) parent into a leaf, so cascade: a fully deleted run of
        # text is removed from its end back to its start.
        work = [node_id for node_id in eligible if not self._children_by_parent.get(node_id)]
        removed = 0
        while work:
            node_id = work.pop()
            if node_id not in self.nodes or self._children_by_parent.get(node_id):
                continue
            removed += 1
            parent = self.nodes[node_id][0]
            del self.nodes[node_id]
            del self._depth[node_id]
            self._order.remove(node_id)
            siblings = self._children_by_parent.get(parent, [])
            siblings.remove(node_id)
            if not siblings:
                self._children_by_parent.pop(parent, None)
            self._children_by_parent.pop(node_id, None)
            self.operations.pop(node_id, None)
            for delete in self._deletes_by_target.pop(node_id):
                self.operations.pop(delete.id, None)
            if parent in eligible and not self._children_by_parent.get(parent):
                work.append(parent)  # type: ignore[arg-type]
        return removed


class Relay:
    """In-memory relay used by the demo and unit tests (append-only log per room)."""

    def __init__(self) -> None:
        self.rooms: Dict[str, Dict[NodeId, Operation]] = {}
        self.connected: Dict[str, Set["Client"]] = {}
        self.bytes_forwarded = 0

    def connect(self, client: "Client", room: str = "default") -> None:
        self.connected.setdefault(room, set()).add(client)
        self.sync(client, room)

    def disconnect(self, client: "Client", room: str = "default") -> None:
        self.connected.get(room, set()).discard(client)

    def publish(self, client: "Client", operation: Operation, room: str = "default") -> None:
        log = self.rooms.setdefault(room, {})
        if operation.id in log:
            return
        log[operation.id] = operation
        for peer in self.connected.get(room, set()):
            if peer is not client:
                self.bytes_forwarded += len(operation.to_bytes())
                peer.receive(operation)

    def sync(self, client: "Client", room: str = "default") -> int:
        missing = self.missing(room, client.crdt.summary)
        for operation in missing:
            self.bytes_forwarded += len(operation.to_bytes())
            client.receive(operation)
        return len(missing)

    def missing(self, room: str, summary: Dict[str, int]) -> List[Operation]:
        return [op for op in self.rooms.get(room, {}).values()
                if op.op_id.counter > summary.get(op.op_id.replica, 0)]

    def log_metadata_bytes(self, room: str = "default") -> int:
        return sum(len(operation.to_bytes()) for operation in self.rooms.get(room, {}).values())


class Client:
    def __init__(self, replica_id: str, relay: Relay, room: str = "default") -> None:
        self.crdt = RGA(replica_id)
        self.relay = relay
        self.room = room
        self.online = False
        self._outbox: List[Operation] = []

    def connect(self) -> None:
        self.online = True
        self.relay.connect(self, self.room)
        self.flush()

    def disconnect(self) -> None:
        self.online = False
        self.relay.disconnect(self, self.room)

    def receive(self, operation: Operation) -> None:
        self.crdt.apply(operation)

    def submit(self, operation: Operation) -> Operation:
        self.crdt.apply(operation)
        self._outbox.append(operation)
        self.flush()
        return operation

    def flush(self) -> None:
        if not self.online:
            return
        while self._outbox:
            self.relay.publish(self, self._outbox.pop(0), self.room)
        self.relay.sync(self, self.room)

    def insert(self, index: int, value: str) -> Operation:
        return self.submit(self.crdt.make_insert(index, value))

    def insert_text(self, index: int, text: str) -> List[Operation]:
        operations = self.crdt.make_inserts(index, text)
        for operation in operations:
            self.crdt.apply(operation)
            self._outbox.append(operation)
        self.flush()
        return operations

    def delete(self, index: int) -> Operation:
        return self.submit(self.crdt.make_delete(index))

    def text(self) -> str:
        return self.crdt.text()


def shuffled_delivery(clients: Iterable[Client], operations: Iterable[Operation], seed: int = 7) -> None:
    """Broadcast duplicated operations in a deterministic shuffled order."""
    queue = list(operations)
    queue.extend(queue[:])
    random.Random(seed).shuffle(queue)
    clients_list = list(clients)
    for operation in queue:
        for client in clients_list:
            client.receive(operation)


def synchronization_report(relay: Relay, clients: Iterable[Client], room: str = "default") -> dict:
    client_list = list(clients)
    return {
        "document_hashes": [client.crdt.document_hash() for client in client_list],
        "converged": len({client.crdt.document_hash() for client in client_list}) == 1,
        "relay_log_bytes": relay.log_metadata_bytes(room),
        "relay_forwarded_bytes": relay.bytes_forwarded,
        "tombstones": [client.crdt.tombstone_count() for client in client_list],
        "metadata_bytes": [client.crdt.metadata_bytes() for client in client_list],
    }
