# slotledger

> Version 0.1.0. The API may change before 1.0.

Some steps must not run twice: publishing a post, charging a card, sending the weekly email. They
run twice anyway. A webhook provider redelivers an event because your 200 came back late. A caller
times out and retries while the first attempt is still working. Two cron windows overlap and both
pick up the same job. The usual fix is a "have we done this?" check written into the handler, and
it usually has a gap between the check and the write that two concurrent runs can both get through.

`slotledger` keeps that check in one place and enforces it with the database schema. It records
each attempt in a SQLite file and refuses a new attempt when:

- **the key was already committed**: this piece of work already happened, in any slot; or
- **the slot is already held**: something else already happened, or is happening, in this slot.

Both rules are `UNIQUE` constraints, and every claim runs inside a `BEGIN IMMEDIATE` transaction,
so they hold across threads and processes even if your own code races. Zero runtime dependencies;
Python 3.9+.

## Install

```
pip install slotledger
```

## Usage

```python
from slotledger import SlotLedger

ledger = SlotLedger.sqlite("ledger.sqlite")


class NotSent(Exception):
    """Raised by send() only when it is sure nothing went out."""


def send(event):                      # your side effect
    print("sending", event["id"])
    return "msg-" + event["id"]


def handle(event):
    r = ledger.claim("newsletter", event["week"], event["id"], stale_after=600)
    if not r:
        print("skipped:", r.message)
        return
    ledger.reserve(r.token)           # about to cause the side effect
    try:
        message_id = send(event)
    except NotSent as e:
        ledger.fail(r.token, str(e))  # known clean: slot and key are free to retry
        raise
    except Exception as e:
        ledger.flag(r.token, str(e))  # outcome unknown: slot and key stay held for a person
        raise
    ledger.commit(r.token, ref=message_id)


event = {"id": "evt_81", "week": "2026-W49"}
handle(event)  # sending evt_81
handle(event)  # skipped: key 'evt_81' was already committed in slot '2026-W49'
```

`claim` never raises for a duplicate. It returns a falsy `ClaimResult` whose `refusal` is one of:

| `Refusal`       | Meaning                                                          |
|-----------------|------------------------------------------------------------------|
| `KEY_COMMITTED` | this key already completed, in this slot or another               |
| `KEY_IN_FLIGHT` | this key belongs to an attempt that has not finished              |
| `SLOT_HELD`     | another key holds the slot (pending, reserved, committed, or flagged) |

`ledger.check(...)` answers the same question without writing anything, for dry runs. Only `claim`
is authoritative.

### States

```
pending ──reserve──▶ reserved ──commit──▶ committed
   │                    │
   ├──fail──────────────┴──▶ failed            (frees slot and key)
   └──flag──────────────┬──▶ needs_attention   (holds both until commit or fail)
```

- **pending**: claimed, nothing done yet.
- **reserved**: the side effect is about to happen or is happening.
- **committed**: it happened. The key can never be claimed again.
- **failed**: you know it did not happen. The slot and the key can be claimed again.
- **needs_attention**: it might have happened. Nothing takes this over automatically. A person
  resolves it with `commit` (it did happen) or `fail` (it did not).

The hard part is the difference between the last two. A failure is only "clean" when you know the
effect did not happen: the API refused the request, validation failed before sending. A timeout
mid-request, a dropped connection or a crash after `reserve` are not clean, because the effect may
have landed. Mark those with `flag`, not `fail`. Releasing the key on an unclear failure is how a
retry double-publishes.

### Timeouts and abandoned attempts

By default an unfinished attempt is never assumed dead. Pass `stale_after=seconds` to `claim` to
deal with an attempt that has not been updated for that long:

- a stale **pending** attempt never started the effect, so the new claim takes it over. The old
  worker's token stops working, so a worker that wakes up late gets a `TransitionError`;
- a stale **reserved** attempt may have caused the effect, so it is moved to `needs_attention`
  and the claim is refused. It is never freed silently. If its worker does finish later, it can
  still `commit`.

### Stores

`SlotLedger(store)` accepts any object with the `Store` protocol. Two are included:

- `SQLiteStore(path)`: durable, safe across threads and processes on one machine.
- `MemoryStore()`: lock-guarded, in-process, for tests.

## What it guarantees

- At most one attempt per `(namespace, slot)`. The slot is reused only after a failure or a stale lease.
- At most one live attempt per `(namespace, key)`. A committed key stays committed.
- Both rules are in the SQLite schema (`UNIQUE (namespace, slot)` and a partial unique index on
  `(namespace, key)` over live states). A constraint hit is reported as a refusal, not an exception.

## Non-goals

- **Not a queue.** It does not store or deliver work. It records whether work was done.
- **Not a scheduler.** It does not decide when anything runs. Slots are names you choose.
- **Not a distributed lock.** One SQLite file on one machine. It does not coordinate hosts over a
  network, and SQLite on a network file share is not safe.
- **Not exactly-once.** It cannot make an external API transactional. If a crash lands between the
  side effect and `commit`, the attempt stays `reserved` (or becomes `needs_attention` once
  stale) until a person checks what happened. It refuses to guess.

## Example adapter: scheduled YouTube uploads

slotledger came out of a pipeline that schedules one upload per channel per day. The domain mapping
lives in the caller, not in the library:

```python
from slotledger import SlotLedger

ledger = SlotLedger.sqlite(ledger_path)

def schedule_upload(channel: str, publish_date: str, video_number: int, upload):
    r = ledger.claim(
        namespace=f"youtube:{channel}",
        slot=publish_date,                # one video per channel per day
        key=f"video-{video_number}",      # a video is never uploaded twice
        data={"video_number": video_number},
    )
    if not r:
        return r.message                  # "slot '2026-12-01' is already held by key 'video-84' (state committed)"
    ledger.reserve(r.token)               # the upload is starting
    try:
        video_id = upload()
    except Exception as e:
        ledger.flag(r.token, f"upload interrupted: {e}")   # a draft may exist in Studio
        raise
    ledger.commit(r.token, ref=video_id)  # scheduled
```

## Development

```
python -m venv .venv
.venv\Scripts\python -m pip install -e .[test]
.venv\Scripts\python -m pytest
```

The tests cover webhook redelivery, timeout-then-retry, clean versus suspect failures, and real
concurrent claims: 16 threads and 8 separate processes against one SQLite file, each racing for
the same slot or the same key. There is no CI; run the suite locally before a release.

## License

MIT
