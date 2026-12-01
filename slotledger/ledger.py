"""The public ledger API."""
from __future__ import annotations

import time
import uuid
from pathlib import Path
from typing import Any, Callable, List, Mapping, Optional, Sequence, Union

from ._model import (
    COMMITTED,
    FAILED,
    NEEDS_ATTENTION,
    RESERVED,
    Attempt,
    ClaimResult,
    check_name,
    decide,
    is_stale_reserved,
)
from .stores import SQLiteStore, Store


class SlotLedger:
    """Records attempts to run a side-effecting step, so it happens at most once per slot and per key.

    * A **namespace** groups slots and keys (one per queue, channel, tenant...).
    * A **slot** is the place the effect lands, e.g. ``"2026-12-01"``. One attempt per slot.
    * A **key** identifies the work, e.g. a webhook delivery id. Once committed, never run again.

    An attempt moves ``pending -> reserved -> committed``. It can stop at ``failed`` (you know the
    effect did not happen: slot and key are freed for a retry) or at ``needs_attention`` (it might
    have happened: both stay held until a person calls :meth:`commit` or :meth:`fail`). When in
    doubt, :meth:`flag` rather than :meth:`fail`.

    :meth:`claim` never raises for a duplicate: it returns a falsy :class:`ClaimResult` that says
    which rule refused it. State changes take the token from the claim and raise
    :class:`TransitionError` if that token was superseded or the move is not allowed.
    """

    def __init__(self, store: Store, *, clock: Callable[[], float] = time.time):
        self.store = store
        self.clock = clock

    @classmethod
    def sqlite(cls, path: Union[str, Path], **kwargs: Any) -> "SlotLedger":
        """A ledger backed by a SQLite file at ``path`` (created if missing)."""
        return cls(SQLiteStore(path), **kwargs)

    # claiming ------------------------------------------------------------------------------------
    def check(self, namespace: str, slot: str, key: str, *,
              stale_after: Optional[float] = None) -> ClaimResult:
        """Say whether :meth:`claim` would succeed right now, without writing anything.

        The answer can change before you act on it; only :meth:`claim` is authoritative.
        """
        check_name("namespace", namespace)
        check_name("slot", slot)
        check_name("key", key)
        refused = decide(self.store.find_slot(namespace, slot), self.store.find_live_key(namespace, key),
                         self.clock(), stale_after)
        return refused if refused is not None else ClaimResult(True)

    def claim(self, namespace: str, slot: str, key: str, *, data: Optional[Mapping[str, Any]] = None,
              stale_after: Optional[float] = None) -> ClaimResult:
        """Claim ``slot`` for ``key`` and record a ``pending`` attempt.

        Refused (falsy result) when the key was already committed, the key is owned by an
        unfinished attempt, or the slot is held by another attempt.

        With ``stale_after`` (seconds), an attempt not updated for that long is handled by what it
        may already have done:

        * ``pending``: nothing was started, so it is taken over. Its old token stops working.
        * ``reserved``: the effect may have happened, so it is moved to ``needs_attention`` and
          keeps its slot and key. The claim is refused; a person decides with ``commit``/``fail``.
        * ``needs_attention`` is never taken over.

        ``data`` is any JSON-serialisable mapping kept with the attempt.
        """
        pre = self.check(namespace, slot, key, stale_after=stale_after)
        if not pre and not is_stale_reserved(pre.existing, self.clock(), stale_after):
            return pre  # fast path: readable refusal without taking the write lock
        return self.store.claim(namespace, slot, key, token=uuid.uuid4().hex,
                                data=data, now=self.clock(), stale_after=stale_after)

    # state changes -------------------------------------------------------------------------------
    def reserve(self, token: str) -> Attempt:
        """``pending -> reserved``: you are about to cause the side effect. Also renews the lease."""
        return self.store.transition(token, RESERVED, now=self.clock())

    def commit(self, token: str, *, ref: Optional[str] = None) -> Attempt:
        """``reserved|needs_attention -> committed``: the effect happened. ``ref`` is its external id."""
        return self.store.transition(token, COMMITTED, now=self.clock(), ref=ref)

    def fail(self, token: str, reason: str) -> Attempt:
        """``pending|reserved|needs_attention -> failed``: you KNOW nothing happened; slot and key are freed.

        If the effect may have happened (a timeout mid-request, a lost response), use :meth:`flag`.
        """
        return self.store.transition(token, FAILED, now=self.clock(), reason=reason)

    def flag(self, token: str, reason: str) -> Attempt:
        """``pending|reserved -> needs_attention``: the effect may have happened; a person must look."""
        return self.store.transition(token, NEEDS_ATTENTION, now=self.clock(), reason=reason)

    # reading -------------------------------------------------------------------------------------
    def get(self, namespace: str, slot: str) -> Optional[Attempt]:
        """The attempt in ``slot``, in any state."""
        return self.store.find_slot(namespace, slot)

    def committed_key(self, namespace: str, key: str) -> Optional[Attempt]:
        """The committed attempt for ``key``, if there is one."""
        a = self.store.find_live_key(namespace, key)
        return a if a is not None and a.state == COMMITTED else None

    def attempts(self, namespace: str, states: Optional[Sequence[str]] = None) -> List[Attempt]:
        """Attempts in ``namespace``, oldest first, optionally only those in ``states``."""
        return self.store.attempts(namespace, states)
