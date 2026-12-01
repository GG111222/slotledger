"""Data types, states and the claim decision shared by every store."""
from __future__ import annotations

import enum
from dataclasses import dataclass
from typing import Any, Mapping, Optional

PENDING = "pending"
RESERVED = "reserved"
COMMITTED = "committed"
FAILED = "failed"
NEEDS_ATTENTION = "needs_attention"

STATES = (PENDING, RESERVED, COMMITTED, FAILED, NEEDS_ATTENTION)

#: States in which an attempt still owns its key. ``failed`` releases the key so it can be retried.
LIVE_STATES = (PENDING, RESERVED, COMMITTED, NEEDS_ATTENTION)

#: The only state a newer attempt may take over once its lease is stale: nothing was started yet.
#: A stale ``reserved`` attempt may already have caused the effect, so it is moved to
#: ``needs_attention`` instead and keeps holding its slot and key.
TAKEOVER_STATES = (PENDING,)

STALE_RESERVED_REASON = "lease expired while reserved; the effect may have happened"

#: Allowed transitions: target state -> states it may be reached from.
TRANSITIONS: Mapping[str, tuple] = {
    RESERVED: (PENDING,),
    COMMITTED: (RESERVED, NEEDS_ATTENTION),
    FAILED: (PENDING, RESERVED, NEEDS_ATTENTION),
    NEEDS_ATTENTION: (PENDING, RESERVED),
}


class SlotLedgerError(Exception):
    """Base class for slotledger errors."""


class TransitionError(SlotLedgerError):
    """A state change was asked for that the attempt cannot make.

    Raised when the token is unknown, was superseded by a newer attempt after its lease went
    stale, or the attempt is in a state the target cannot be reached from.
    """


class Refusal(str, enum.Enum):
    """Why a claim was refused."""

    #: Another attempt holds this slot (pending, reserved, committed or needs_attention).
    SLOT_HELD = "slot_held"
    #: This key was already committed, in this slot or any other.
    KEY_COMMITTED = "key_committed"
    #: This key is owned by an attempt that has not finished yet.
    KEY_IN_FLIGHT = "key_in_flight"


@dataclass(frozen=True)
class Attempt:
    """One row of the ledger: an attempt to run the step for ``key`` in ``slot``."""

    namespace: str
    slot: str
    key: str
    state: str
    token: str
    data: Optional[Mapping[str, Any]]
    reason: Optional[str]
    ref: Optional[str]
    created_at: float
    updated_at: float


@dataclass(frozen=True)
class ClaimResult:
    """Outcome of :meth:`SlotLedger.claim` or :meth:`SlotLedger.check`.

    ``ok`` is true when the claim succeeded (or, for ``check``, would succeed). When it is false,
    ``refusal`` says why and ``existing`` is the attempt that blocked it.
    """

    ok: bool
    attempt: Optional[Attempt] = None
    refusal: Optional[Refusal] = None
    existing: Optional[Attempt] = None

    def __bool__(self) -> bool:
        return self.ok

    @property
    def token(self) -> str:
        if self.attempt is None:
            raise SlotLedgerError("no token: the claim was refused or was only a check")
        return self.attempt.token

    @property
    def message(self) -> str:
        if self.ok:
            return "ok"
        e = self.existing
        if self.refusal is Refusal.KEY_COMMITTED and e is not None:
            return f"key {e.key!r} was already committed in slot {e.slot!r}"
        if self.refusal is Refusal.KEY_IN_FLIGHT and e is not None:
            return f"key {e.key!r} is already being processed in slot {e.slot!r} (state {e.state})"
        if self.refusal is Refusal.SLOT_HELD and e is not None:
            return f"slot {e.slot!r} is already held by key {e.key!r} (state {e.state})"
        return str(self.refusal.value if self.refusal else "refused")


def _old(a: Attempt, now: float, stale_after: Optional[float]) -> bool:
    return stale_after is not None and a.updated_at <= now - stale_after


def is_stale(a: Attempt, now: float, stale_after: Optional[float]) -> bool:
    """A ``pending`` attempt not updated for ``stale_after`` seconds: safe to take over."""
    return a.state in TAKEOVER_STATES and _old(a, now, stale_after)


def is_stale_reserved(a: Optional[Attempt], now: float, stale_after: Optional[float]) -> bool:
    """A ``reserved`` attempt not updated for ``stale_after`` seconds: to be flagged, not taken over."""
    return a is not None and a.state == RESERVED and _old(a, now, stale_after)


def decide(slot_row: Optional[Attempt], key_row: Optional[Attempt], now: float,
           stale_after: Optional[float]) -> Optional[ClaimResult]:
    """Return a refusal, or ``None`` if the claim may go ahead.

    ``slot_row`` is the attempt currently in the slot (any state); ``key_row`` is the attempt that
    currently owns the key (a live state), if any. Key checks come first so a redelivery of
    finished work is reported as ``KEY_COMMITTED`` rather than as a busy slot.
    """
    if key_row is not None:
        if key_row.state == COMMITTED:
            return ClaimResult(False, refusal=Refusal.KEY_COMMITTED, existing=key_row)
        if not is_stale(key_row, now, stale_after):
            return ClaimResult(False, refusal=Refusal.KEY_IN_FLIGHT, existing=key_row)
    if slot_row is not None and slot_row.state != FAILED and not is_stale(slot_row, now, stale_after):
        return ClaimResult(False, refusal=Refusal.SLOT_HELD, existing=slot_row)
    return None


def check_name(what: str, value: str) -> str:
    if not isinstance(value, str) or not value:
        raise ValueError(f"{what} must be a non-empty string, got {value!r}")
    return value
