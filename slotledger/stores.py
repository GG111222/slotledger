"""Storage backends.

A store owns atomicity. ``claim`` and ``transition`` must each be one indivisible step, so that two
callers racing for the same slot or key can never both succeed. ``SQLiteStore`` gets this from a
``BEGIN IMMEDIATE`` transaction *and* from unique constraints in the schema; ``MemoryStore`` gets it
from a lock and is meant for tests and single-process use.
"""
from __future__ import annotations

import json
import sqlite3
import threading
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Dict, Iterator, List, Mapping, Optional, Protocol, Sequence, Union

from ._model import (
    FAILED,
    LIVE_STATES,
    NEEDS_ATTENTION,
    PENDING,
    STALE_RESERVED_REASON,
    STATES,
    TRANSITIONS,
    Attempt,
    ClaimResult,
    TransitionError,
    decide,
    is_stale_reserved,
)


class Store(Protocol):
    """What :class:`~slotledger.SlotLedger` needs from a backend."""

    def find_slot(self, namespace: str, slot: str) -> Optional[Attempt]:
        """The attempt in this slot, in any state."""

    def find_live_key(self, namespace: str, key: str) -> Optional[Attempt]:
        """The attempt that owns this key (pending, reserved, committed or needs_attention)."""

    def claim(self, namespace: str, slot: str, key: str, *, token: str,
              data: Optional[Mapping[str, Any]], now: float,
              stale_after: Optional[float]) -> ClaimResult:
        """Atomically decide and, if allowed, record a new pending attempt."""

    def transition(self, token: str, to_state: str, *, now: float,
                   reason: Optional[str] = None, ref: Optional[str] = None) -> Attempt:
        """Atomically move the attempt with this token to ``to_state``."""

    def by_token(self, token: str) -> Optional[Attempt]:
        """The attempt with this token, if it is still current."""

    def attempts(self, namespace: str, states: Optional[Sequence[str]] = None) -> List[Attempt]:
        """Attempts in a namespace, oldest first, optionally filtered by state."""


def _transition_error(token: str, current: Optional[Attempt], to_state: str) -> TransitionError:
    if current is None:
        return TransitionError(
            f"unknown token {token!r}: it never existed or a newer attempt took over its slot")
    return TransitionError(
        f"cannot move {current.slot!r} from {current.state} to {to_state} "
        f"(allowed from: {', '.join(TRANSITIONS[to_state])})")


# --------------------------------------------------------------------------------------- SQLite

_LIVE_SQL = ", ".join(f"'{s}'" for s in LIVE_STATES)
_STATES_SQL = ", ".join(f"'{s}'" for s in STATES)

SCHEMA = f"""
CREATE TABLE IF NOT EXISTS slotledger_attempts (
    id          INTEGER PRIMARY KEY,
    namespace   TEXT NOT NULL,
    slot        TEXT NOT NULL,
    key         TEXT NOT NULL,
    state       TEXT NOT NULL CHECK (state IN ({_STATES_SQL})),
    token       TEXT NOT NULL UNIQUE,
    data        TEXT,
    reason      TEXT,
    ref         TEXT,
    created_at  REAL NOT NULL,
    updated_at  REAL NOT NULL,
    -- one attempt per slot: a slot is reused only when its attempt failed or went stale
    UNIQUE (namespace, slot)
);
-- a key can be live in at most one slot; a failed attempt releases its key for a retry
CREATE UNIQUE INDEX IF NOT EXISTS slotledger_live_key
    ON slotledger_attempts (namespace, key) WHERE state IN ({_LIVE_SQL});
"""

_COLUMNS = "namespace, slot, key, state, token, data, reason, ref, created_at, updated_at"


def _row(r: Optional[sqlite3.Row]) -> Optional[Attempt]:
    if r is None:
        return None
    return Attempt(
        namespace=r["namespace"], slot=r["slot"], key=r["key"], state=r["state"], token=r["token"],
        data=json.loads(r["data"]) if r["data"] is not None else None, reason=r["reason"],
        ref=r["ref"], created_at=r["created_at"], updated_at=r["updated_at"])


class SQLiteStore:
    """Durable store in a single SQLite file, safe across threads and processes on one machine.

    Every call opens its own short-lived connection, so a ``SQLiteStore`` can be shared between
    threads. Writers serialise on ``BEGIN IMMEDIATE``; the unique constraints catch anything that
    gets past that, and a constraint hit is reported as a refusal, not an exception.
    """

    def __init__(self, path: Union[str, Path], *, timeout: float = 30.0):
        self.path = str(path)
        self.timeout = timeout
        if self.path == ":memory:":
            raise ValueError("use MemoryStore for an in-memory ledger; ':memory:' is per-connection in SQLite")
        Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        with self._conn() as c:
            c.executescript(SCHEMA)

    @contextmanager
    def _conn(self) -> Iterator[sqlite3.Connection]:
        c = sqlite3.connect(self.path, timeout=self.timeout, isolation_level=None)
        c.row_factory = sqlite3.Row
        try:
            yield c
        finally:
            c.close()

    # reads -----------------------------------------------------------------------------------
    def _find_slot(self, c: sqlite3.Connection, namespace: str, slot: str) -> Optional[Attempt]:
        return _row(c.execute(f"SELECT {_COLUMNS} FROM slotledger_attempts WHERE namespace=? AND slot=?",
                              (namespace, slot)).fetchone())

    def _find_live_key(self, c: sqlite3.Connection, namespace: str, key: str) -> Optional[Attempt]:
        return _row(c.execute(
            f"SELECT {_COLUMNS} FROM slotledger_attempts WHERE namespace=? AND key=? AND state IN ({_LIVE_SQL})",
            (namespace, key)).fetchone())

    def find_slot(self, namespace: str, slot: str) -> Optional[Attempt]:
        with self._conn() as c:
            return self._find_slot(c, namespace, slot)

    def find_live_key(self, namespace: str, key: str) -> Optional[Attempt]:
        with self._conn() as c:
            return self._find_live_key(c, namespace, key)

    def by_token(self, token: str) -> Optional[Attempt]:
        with self._conn() as c:
            return _row(c.execute(f"SELECT {_COLUMNS} FROM slotledger_attempts WHERE token=?",
                                  (token,)).fetchone())

    def attempts(self, namespace: str, states: Optional[Sequence[str]] = None) -> List[Attempt]:
        sql = f"SELECT {_COLUMNS} FROM slotledger_attempts WHERE namespace=?"
        args: list = [namespace]
        if states:
            sql += f" AND state IN ({','.join('?' * len(states))})"
            args += list(states)
        with self._conn() as c:
            return [_row(r) for r in c.execute(sql + " ORDER BY created_at, id", args)]  # type: ignore[misc]

    # writes ----------------------------------------------------------------------------------
    def claim(self, namespace: str, slot: str, key: str, *, token: str,
              data: Optional[Mapping[str, Any]], now: float,
              stale_after: Optional[float]) -> ClaimResult:
        blob = json.dumps(dict(data), sort_keys=True) if data is not None else None
        with self._conn() as c:
            c.execute("BEGIN IMMEDIATE")
            try:
                slot_row = self._find_slot(c, namespace, slot)
                key_row = self._find_live_key(c, namespace, key)
                stale_tokens = {a.token for a in (slot_row, key_row) if is_stale_reserved(a, now, stale_after)}
                for t in stale_tokens:
                    # A stale reservation may have caused the effect: hold it for a person.
                    c.execute("UPDATE slotledger_attempts SET state=?, reason=?, updated_at=? WHERE token=?",
                              (NEEDS_ATTENTION, STALE_RESERVED_REASON, now, t))
                if stale_tokens:
                    slot_row = self._find_slot(c, namespace, slot)
                    key_row = self._find_live_key(c, namespace, key)
                refused = decide(slot_row, key_row, now, stale_after)
                if refused is not None:
                    c.execute("COMMIT" if stale_tokens else "ROLLBACK")
                    return refused
                if key_row is not None and key_row.slot != slot:
                    # The key's previous attempt went stale in another slot: release the key there.
                    c.execute("UPDATE slotledger_attempts SET state=?, reason=?, updated_at=? WHERE token=?",
                              (FAILED, "lease expired; key reclaimed by a newer attempt", now, key_row.token))
                if slot_row is not None:
                    c.execute(
                        """UPDATE slotledger_attempts
                           SET key=?, state=?, token=?, data=?, reason=NULL, ref=NULL, created_at=?, updated_at=?
                           WHERE namespace=? AND slot=?""",
                        (key, PENDING, token, blob, now, now, namespace, slot))
                else:
                    c.execute(
                        f"INSERT INTO slotledger_attempts ({_COLUMNS}) VALUES (?,?,?,?,?,?,NULL,NULL,?,?)",
                        (namespace, slot, key, PENDING, token, blob, now, now))
                c.execute("COMMIT")
            except sqlite3.IntegrityError:
                c.execute("ROLLBACK")
                # The schema refused a second live row for this slot or key. Report it the same way
                # the pre-check would; if the rows no longer explain it, it is a real error.
                refused = decide(self._find_slot(c, namespace, slot),
                                 self._find_live_key(c, namespace, key), now, stale_after)
                if refused is None:
                    raise
                return refused
            except BaseException:
                if c.in_transaction:
                    c.execute("ROLLBACK")
                raise
            return ClaimResult(True, attempt=self._find_slot(c, namespace, slot))

    def transition(self, token: str, to_state: str, *, now: float,
                   reason: Optional[str] = None, ref: Optional[str] = None) -> Attempt:
        allowed = TRANSITIONS[to_state]
        with self._conn() as c:
            c.execute("BEGIN IMMEDIATE")
            try:
                cur = c.execute(
                    f"""UPDATE slotledger_attempts
                        SET state=?, reason=COALESCE(?, reason), ref=COALESCE(?, ref), updated_at=?
                        WHERE token=? AND state IN ({','.join('?' * len(allowed))})""",
                    (to_state, reason, ref, now, token, *allowed))
                row = _row(c.execute(f"SELECT {_COLUMNS} FROM slotledger_attempts WHERE token=?",
                                     (token,)).fetchone())
                if cur.rowcount != 1:
                    c.execute("ROLLBACK")
                    raise _transition_error(token, row, to_state)
                c.execute("COMMIT")
            except BaseException:
                if c.in_transaction:
                    c.execute("ROLLBACK")
                raise
        assert row is not None
        return row


# --------------------------------------------------------------------------------------- memory

class MemoryStore:
    """In-process store guarded by a lock. For tests and short-lived single-process use."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._by_slot: Dict[tuple, Attempt] = {}

    @staticmethod
    def _copy(a: Attempt, **changes: Any) -> Attempt:
        fields = dict(a.__dict__)
        fields.update(changes)
        if fields.get("data") is not None:
            fields["data"] = json.loads(json.dumps(dict(fields["data"])))
        return Attempt(**fields)

    def _find_live_key(self, namespace: str, key: str) -> Optional[Attempt]:
        for a in self._by_slot.values():
            if a.namespace == namespace and a.key == key and a.state in LIVE_STATES:
                return a
        return None

    def find_slot(self, namespace: str, slot: str) -> Optional[Attempt]:
        with self._lock:
            return self._by_slot.get((namespace, slot))

    def find_live_key(self, namespace: str, key: str) -> Optional[Attempt]:
        with self._lock:
            return self._find_live_key(namespace, key)

    def by_token(self, token: str) -> Optional[Attempt]:
        with self._lock:
            return next((a for a in self._by_slot.values() if a.token == token), None)

    def attempts(self, namespace: str, states: Optional[Sequence[str]] = None) -> List[Attempt]:
        with self._lock:
            rows = [a for a in self._by_slot.values()
                    if a.namespace == namespace and (not states or a.state in states)]
        return sorted(rows, key=lambda a: a.created_at)

    def claim(self, namespace: str, slot: str, key: str, *, token: str,
              data: Optional[Mapping[str, Any]], now: float,
              stale_after: Optional[float]) -> ClaimResult:
        with self._lock:
            slot_row = self._by_slot.get((namespace, slot))
            key_row = self._find_live_key(namespace, key)
            for a in {id(x): x for x in (slot_row, key_row) if is_stale_reserved(x, now, stale_after)}.values():
                self._by_slot[(a.namespace, a.slot)] = self._copy(
                    a, state=NEEDS_ATTENTION, reason=STALE_RESERVED_REASON, updated_at=now)
            slot_row = self._by_slot.get((namespace, slot))
            key_row = self._find_live_key(namespace, key)
            refused = decide(slot_row, key_row, now, stale_after)
            if refused is not None:
                return refused
            if key_row is not None and key_row.slot != slot:
                self._by_slot[(namespace, key_row.slot)] = self._copy(
                    key_row, state=FAILED, reason="lease expired; key reclaimed by a newer attempt", updated_at=now)
            new = Attempt(namespace=namespace, slot=slot, key=key, state=PENDING, token=token,
                          data=json.loads(json.dumps(dict(data))) if data is not None else None,
                          reason=None, ref=None, created_at=now, updated_at=now)
            self._by_slot[(namespace, slot)] = new
            return ClaimResult(True, attempt=new)

    def transition(self, token: str, to_state: str, *, now: float,
                   reason: Optional[str] = None, ref: Optional[str] = None) -> Attempt:
        with self._lock:
            current = next((a for a in self._by_slot.values() if a.token == token), None)
            if current is None or current.state not in TRANSITIONS[to_state]:
                raise _transition_error(token, current, to_state)
            new = self._copy(current, state=to_state, updated_at=now,
                             reason=reason if reason is not None else current.reason,
                             ref=ref if ref is not None else current.ref)
            self._by_slot[(current.namespace, current.slot)] = new
            return new
