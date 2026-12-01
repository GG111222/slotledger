from __future__ import annotations

import multiprocessing as mp
import sqlite3
import threading

import pytest

from slotledger import (
    COMMITTED,
    FAILED,
    NEEDS_ATTENTION,
    PENDING,
    RESERVED,
    MemoryStore,
    Refusal,
    SlotLedger,
    SQLiteStore,
    TransitionError,
)

import _workers

NS = "webhooks"


class Clock:
    def __init__(self, t: float = 1_000_000.0):
        self.t = t

    def __call__(self) -> float:
        return self.t

    def advance(self, seconds: float) -> None:
        self.t += seconds


@pytest.fixture
def clock():
    return Clock()


@pytest.fixture(params=["memory", "sqlite"])
def ledger(request, tmp_path, clock):
    store = MemoryStore() if request.param == "memory" else SQLiteStore(tmp_path / "ledger.sqlite")
    return SlotLedger(store, clock=clock)


def run_to_commit(ledger, slot, key, ref=None):
    r = ledger.claim(NS, slot, key)
    assert r, r.message
    ledger.reserve(r.token)
    return ledger.commit(r.token, ref=ref)


# ----------------------------------------------------------------------------- happy path

def test_claim_reserve_commit(ledger):
    r = ledger.claim(NS, "2026-12-01", "evt_1", data={"attempt": 1})
    assert r.ok and r.attempt.state == PENDING and r.attempt.data == {"attempt": 1}
    assert ledger.reserve(r.token).state == RESERVED
    done = ledger.commit(r.token, ref="ext-42")
    assert done.state == COMMITTED and done.ref == "ext-42"
    assert ledger.get(NS, "2026-12-01").state == COMMITTED
    assert ledger.committed_key(NS, "evt_1").slot == "2026-12-01"


def test_namespaces_are_independent(ledger):
    run_to_commit(ledger, "s1", "k1")
    assert ledger.claim("other", "s1", "k1")


def test_check_writes_nothing(ledger):
    assert ledger.check(NS, "s1", "k1")
    assert ledger.get(NS, "s1") is None
    assert ledger.attempts(NS) == []


@pytest.mark.parametrize("bad", ["", None, 3])
def test_names_must_be_non_empty_strings(ledger, bad):
    with pytest.raises(ValueError):
        ledger.claim(NS, bad, "k")


# ----------------------------------------------------------------------------- redelivery

def test_redelivery_after_commit_is_refused(ledger):
    run_to_commit(ledger, "s1", "evt_1")
    again = ledger.claim(NS, "s1", "evt_1")
    assert not again and again.refusal is Refusal.KEY_COMMITTED
    assert again.existing.slot == "s1"
    assert "already committed" in again.message


def test_redelivery_into_a_different_slot_is_refused(ledger):
    run_to_commit(ledger, "s1", "evt_1")
    again = ledger.claim(NS, "s2", "evt_1")
    assert again.refusal is Refusal.KEY_COMMITTED
    assert ledger.get(NS, "s2") is None


def test_redelivery_while_in_flight_is_refused(ledger):
    first = ledger.claim(NS, "s1", "evt_1")
    ledger.reserve(first.token)
    again = ledger.claim(NS, "s1", "evt_1")
    assert again.refusal is Refusal.KEY_IN_FLIGHT
    elsewhere = ledger.claim(NS, "s2", "evt_1")
    assert elsewhere.refusal is Refusal.KEY_IN_FLIGHT


def test_slot_held_by_another_key(ledger):
    run_to_commit(ledger, "s1", "evt_1")
    other = ledger.claim(NS, "s1", "evt_2")
    assert other.refusal is Refusal.SLOT_HELD
    assert other.existing.key == "evt_1"


# ----------------------------------------------------------------------------- failure and retry

def test_failed_attempt_frees_slot_and_key(ledger):
    r = ledger.claim(NS, "s1", "evt_1")
    ledger.fail(r.token, "upstream 503")
    assert ledger.get(NS, "s1").state == FAILED
    # same key, same slot
    retry = ledger.claim(NS, "s1", "evt_1")
    assert retry and retry.token != r.token
    ledger.fail(retry.token, "again")
    # same key, another slot; the failed row in s1 does not block it
    assert ledger.claim(NS, "s2", "evt_1")
    # another key can use the failed slot
    assert ledger.claim(NS, "s1", "evt_9")


def test_timeout_then_retry_takes_over_stale_pending_attempt(ledger, clock):
    first = ledger.claim(NS, "s1", "evt_1")
    clock.advance(30)  # worker hangs before starting the effect; caller times out and retries

    # Without a lease, an unfinished attempt is never assumed dead.
    assert ledger.claim(NS, "s1", "evt_1").refusal is Refusal.KEY_IN_FLIGHT
    # Within the lease it is still protected.
    assert ledger.claim(NS, "s1", "evt_1", stale_after=60).refusal is Refusal.KEY_IN_FLIGHT

    clock.advance(31)
    retry = ledger.claim(NS, "s1", "evt_1", stale_after=60)
    assert retry and retry.token != first.token

    # The original worker wakes up and tries to start: its token no longer counts.
    with pytest.raises(TransitionError):
        ledger.reserve(first.token)
    ledger.reserve(retry.token)
    assert ledger.commit(retry.token).state == COMMITTED
    assert len(ledger.attempts(NS)) == 1


def test_stale_reserved_attempt_is_flagged_not_taken_over(ledger, clock):
    # The worker timed out mid-effect (e.g. mid-upload): it may or may not have happened.
    first = ledger.claim(NS, "s1", "evt_1")
    ledger.reserve(first.token)
    clock.advance(120)

    retry = ledger.claim(NS, "s1", "evt_1", stale_after=60)
    assert not retry and retry.refusal is Refusal.KEY_IN_FLIGHT
    held = ledger.get(NS, "s1")
    assert held.state == NEEDS_ATTENTION and "may have happened" in held.reason
    assert held.token == first.token
    # Still held for every later claim, by key or by slot.
    clock.advance(10 ** 6)
    assert ledger.claim(NS, "s2", "evt_1", stale_after=60).refusal is Refusal.KEY_IN_FLIGHT
    assert ledger.claim(NS, "s1", "evt_2", stale_after=60).refusal is Refusal.SLOT_HELD
    # A late worker that did finish can still record it.
    assert ledger.commit(first.token, ref="v1").state == COMMITTED


def test_stale_reserved_slot_is_flagged_on_a_claim_by_another_key(ledger, clock):
    first = ledger.claim(NS, "s1", "evt_1")
    ledger.reserve(first.token)
    clock.advance(120)
    r = ledger.claim(NS, "s1", "evt_2", stale_after=60)
    assert r.refusal is Refusal.SLOT_HELD
    assert ledger.get(NS, "s1").state == NEEDS_ATTENTION


def test_clean_failure_releases_suspect_failure_holds(ledger):
    clean = ledger.claim(NS, "s1", "evt_1")
    ledger.reserve(clean.token)
    ledger.fail(clean.token, "API refused the request before sending")
    assert ledger.claim(NS, "s2", "evt_1")  # known clean: retry allowed anywhere

    suspect = ledger.claim(NS, "s3", "evt_2")
    ledger.reserve(suspect.token)
    ledger.flag(suspect.token, "timed out mid-request")
    assert ledger.claim(NS, "s4", "evt_2").refusal is Refusal.KEY_IN_FLIGHT
    assert ledger.claim(NS, "s3", "evt_3").refusal is Refusal.SLOT_HELD


def test_check_does_not_flag(ledger, clock):
    first = ledger.claim(NS, "s1", "evt_1")
    ledger.reserve(first.token)
    clock.advance(120)
    assert not ledger.check(NS, "s1", "evt_1", stale_after=60)
    assert ledger.get(NS, "s1").state == RESERVED


def test_timeout_but_the_first_attempt_actually_committed(ledger, clock):
    first = ledger.claim(NS, "s1", "evt_1")
    ledger.reserve(first.token)
    ledger.commit(first.token)  # caller timed out before seeing this
    clock.advance(3600)
    retry = ledger.claim(NS, "s1", "evt_1", stale_after=60)
    assert retry.refusal is Refusal.KEY_COMMITTED


def test_stale_key_in_another_slot_is_released(ledger, clock):
    first = ledger.claim(NS, "s1", "evt_1")
    clock.advance(120)
    moved = ledger.claim(NS, "s2", "evt_1", stale_after=60)
    assert moved
    old = ledger.get(NS, "s1")
    assert old.state == FAILED and "lease expired" in old.reason
    with pytest.raises(TransitionError):
        ledger.reserve(first.token)


def test_needs_attention_is_never_taken_over(ledger, clock):
    r = ledger.claim(NS, "s1", "evt_1")
    ledger.reserve(r.token)
    ledger.flag(r.token, "upload finished but no confirmation")
    clock.advance(10 ** 6)
    assert ledger.claim(NS, "s1", "evt_1", stale_after=1).refusal is Refusal.KEY_IN_FLIGHT
    assert ledger.claim(NS, "s1", "evt_2", stale_after=1).refusal is Refusal.SLOT_HELD
    # A person confirms it did happen.
    assert ledger.commit(r.token, ref="found-it").state == COMMITTED


def test_needs_attention_resolved_as_failed(ledger):
    r = ledger.claim(NS, "s1", "evt_1")
    ledger.flag(r.token, "unclear")
    ledger.fail(r.token, "checked: nothing was created")
    assert ledger.claim(NS, "s1", "evt_1")


# ----------------------------------------------------------------------------- transitions

def test_commit_requires_reserve(ledger):
    r = ledger.claim(NS, "s1", "evt_1")
    with pytest.raises(TransitionError, match="pending to committed"):
        ledger.commit(r.token)


def test_terminal_states_stay_terminal(ledger):
    r = ledger.claim(NS, "s1", "evt_1")
    ledger.reserve(r.token)
    ledger.commit(r.token)
    for move in (ledger.reserve, lambda t: ledger.fail(t, "x"), lambda t: ledger.flag(t, "x")):
        with pytest.raises(TransitionError):
            move(r.token)


def test_unknown_token(ledger):
    with pytest.raises(TransitionError, match="unknown token"):
        ledger.reserve("nope")


def test_reason_and_ref_are_kept(ledger):
    r = ledger.claim(NS, "s1", "evt_1")
    ledger.reserve(r.token)
    ledger.flag(r.token, "no confirmation")
    done = ledger.commit(r.token, ref="v123")
    assert done.reason == "no confirmation" and done.ref == "v123"


# ----------------------------------------------------------------------------- concurrency

def _race_threads(ledger, jobs):
    barrier = threading.Barrier(len(jobs))
    results = []
    lock = threading.Lock()

    def go(slot, key):
        barrier.wait()
        r = ledger.claim(NS, slot, key)
        with lock:
            results.append(r)

    threads = [threading.Thread(target=go, args=job) for job in jobs]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    return results


def test_threads_racing_for_one_slot(ledger):
    results = _race_threads(ledger, [("s1", f"evt_{i}") for i in range(16)])
    assert sum(r.ok for r in results) == 1
    assert {r.refusal for r in results if not r.ok} == {Refusal.SLOT_HELD}


def test_threads_racing_with_one_key(ledger):
    results = _race_threads(ledger, [(f"s{i}", "evt_1") for i in range(16)])
    assert sum(r.ok for r in results) == 1
    assert {r.refusal for r in results if not r.ok} == {Refusal.KEY_IN_FLIGHT}
    assert len(ledger.attempts(NS)) == 1


@pytest.mark.parametrize("shape", ["one_slot", "one_key"])
def test_processes_racing_on_one_file(tmp_path, shape):
    path = str(tmp_path / "ledger.sqlite")
    SlotLedger.sqlite(path)  # create the schema before the race
    n = 8
    ctx = mp.get_context("spawn")
    barrier = ctx.Barrier(n)
    out = ctx.Queue()
    jobs = [("s1", f"evt_{i}") if shape == "one_slot" else (f"s{i}", "evt_1") for i in range(n)]
    procs = [ctx.Process(target=_workers.claim_after_barrier, args=(path, barrier, NS, s, k, out))
             for s, k in jobs]
    for p in procs:
        p.start()
    results = [out.get(timeout=120) for _ in procs]
    for p in procs:
        p.join(timeout=60)
        assert p.exitcode == 0
    assert sum(ok for _, _, ok, _ in results) == 1
    assert len(SlotLedger.sqlite(path).attempts(NS)) == 1


# ----------------------------------------------------------------------------- schema invariants

class _BlindStore(SQLiteStore):
    """Simulates a racing caller whose decision reads saw nothing: only the schema can stop it.

    The next ``blind_reads`` reads return None; reads after that (the error-path re-check) are real.
    """

    blind_reads = 0

    def _blind(self):
        if self.blind_reads > 0:
            self.blind_reads -= 1
            return True
        return False

    def _find_slot(self, c, namespace, slot):
        return None if self._blind() else super()._find_slot(c, namespace, slot)

    def _find_live_key(self, c, namespace, key):
        return None if self._blind() else super()._find_live_key(c, namespace, key)


def test_constraint_violation_is_reported_as_refusal(tmp_path, clock):
    store = _BlindStore(tmp_path / "ledger.sqlite")
    ledger = SlotLedger(store, clock=clock)
    assert ledger.claim(NS, "s1", "evt_1")

    # Go straight to the store (no pre-check) with blind decision reads.
    store.blind_reads = 2
    r = store.claim(NS, "s1", "evt_2", token="t2", data=None, now=clock(), stale_after=None)
    assert not r and r.refusal is Refusal.SLOT_HELD
    store.blind_reads = 2
    r = store.claim(NS, "s2", "evt_1", token="t3", data=None, now=clock(), stale_after=None)
    assert not r and r.refusal is Refusal.KEY_IN_FLIGHT
    assert len(ledger.attempts(NS)) == 1


def test_schema_enforces_invariants_without_the_library(tmp_path):
    path = tmp_path / "ledger.sqlite"
    SQLiteStore(path)
    c = sqlite3.connect(str(path))
    ins = ("INSERT INTO slotledger_attempts (namespace, slot, key, state, token, created_at, updated_at) "
           "VALUES (?,?,?,?,?,0,0)")
    c.execute(ins, (NS, "s1", "k1", COMMITTED, "a"))
    with pytest.raises(sqlite3.IntegrityError):
        c.execute(ins, (NS, "s1", "k2", PENDING, "b"))  # second attempt in a slot
    with pytest.raises(sqlite3.IntegrityError):
        c.execute(ins, (NS, "s2", "k1", PENDING, "c"))  # live key twice
    with pytest.raises(sqlite3.IntegrityError):
        c.execute(ins, (NS, "s3", "k3", "scheduled", "d"))  # unknown state
    # failed attempts do not hold their key
    c.execute(ins, (NS, "s4", "k4", FAILED, "e"))
    c.execute(ins, (NS, "s5", "k4", FAILED, "f"))
    c.execute(ins, (NS, "s6", "k4", NEEDS_ATTENTION, "g"))
    c.close()
