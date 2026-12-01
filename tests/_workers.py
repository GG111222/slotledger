"""Top-level worker functions for multiprocessing tests (spawn needs importable functions)."""
from slotledger import SlotLedger


def claim_after_barrier(path, barrier, namespace, slot, key, out):
    ledger = SlotLedger.sqlite(path)
    barrier.wait()
    r = ledger.claim(namespace, slot, key)
    out.put((slot, key, r.ok, r.refusal.value if r.refusal else None))
