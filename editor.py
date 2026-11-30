"""Minimal cursor-based editor façade for the collaborative CRDT.

Works with both the in-memory ``crdt_editor.Client`` and the TCP
``network_client.NetworkClient`` (anything with ``crdt``, ``insert_text``,
``delete`` and ``text``; an optional ``lock`` is honoured).

The cursor is stored as the *ID of the character to its left* (or HEAD), not as
an integer index. When another user inserts or deletes text before the cursor,
the integer position changes but the anchor character does not, so the cursor
stays next to the same text instead of jumping.
"""

from contextlib import nullcontext

from crdt_editor import HEAD, Anchor


class Editor:
    def __init__(self, client) -> None:
        self.client = client
        self._anchor: Anchor = HEAD
        self._lock = getattr(client, "lock", None) or nullcontext()

    @property
    def cursor(self) -> int:
        with self._lock:
            return self.client.crdt.position_after(self._anchor)

    def _anchor_for(self, position: int) -> Anchor:
        return HEAD if position == 0 else self.client.crdt.visible_ids()[position - 1]

    def insert(self, text: str) -> None:
        """Type ``text`` at the cursor; the cursor ends after it."""
        if not text:
            return
        operations = self.client.insert_text(self.cursor, text)
        self._anchor = operations[-1].id

    def backspace(self, count: int = 1) -> int:
        """Delete up to ``count`` characters left of the cursor; return how many."""
        deleted = 0
        for _ in range(count):
            position = self.cursor
            if not position:
                break
            self.client.delete(position - 1)
            with self._lock:
                self._anchor = self._anchor_for(position - 1)
            deleted += 1
        return deleted

    def move(self, position: int) -> None:
        with self._lock:
            if not 0 <= position <= len(self.client.crdt):
                raise IndexError("cursor out of range")
            self._anchor = self._anchor_for(position)

    def left(self, count: int = 1) -> None:
        self.move(max(0, self.cursor - count))

    def right(self, count: int = 1) -> None:
        with self._lock:
            length = len(self.client.crdt)
        self.move(min(length, self.cursor + count))

    def render(self, marker: str = "|") -> str:
        """The document with the cursor shown as ``marker``."""
        with self._lock:
            text = self.client.text()
            position = self.client.crdt.position_after(self._anchor)
        return text[:position] + marker + text[position:]
