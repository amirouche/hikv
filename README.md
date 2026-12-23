# hikv

![hikv](logo.svg)

An ordered key-value store on SQLite, in a single file with zero dependencies.

`hikv` provides thread-safe, synchronous and asynchronous, order-preserving
key-value storage with a connection pool, plus n-tuple stores with pattern
matching — extracted from the [Beyond Babel](https://github.com/amirouche/bb.py)
(`bb.py`) project.

[![Tests](https://github.com/amirouche/hikv/actions/workflows/test.yml/badge.svg)](https://github.com/amirouche/hikv/actions/workflows/test.yml)

> **Experimental**: research software under active development. No backward
> compatibility guarantees until v1.

See [LIMITS.md](LIMITS.md) for sharp edges and deliberate limitations.

## Features

- **Ordered keys** — keys are encoded so that byte-wise (lexicographic) order
  matches value order within each type: `None`, bytes, strings, nested
  tuples, ints (negatives < zero < positives), floats, bools (`False` <
  `True`), UUIDs, and BBH hashes (`hikv.bytes_write` / `hikv.bytes_read`).
  Types are ordered by a type marker byte and never interleave (bools are a
  separate type from ints; ints and floats are separate types too — keep key
  positions homogeneous if you range-scan over them). Range scans and prefix
  queries come for free.
- **SQLite storage, pooled access** — one connection per worker thread, WAL
  mode, writes serialized through a lock so SQLite's single-writer constraint
  is respected while reads stay concurrent. Only one `Hikv` instance may
  have a database file open at a time (`new()` raises `ProgrammingError`
  otherwise); call `hikv.close(db)` to stop workers and release the file.
  `close()` is terminal: `apply()` on a closed instance raises
  `ProgrammingError` (open the file again with a fresh `new()`). `:memory:`
  databases are not supported for the same reason — each pooled connection
  would get its own private database. `hikv.apply(db, fn, readonly=True)`
  runs a read-only apply that skips the write lock; write operations
  (`set`/`delete`) assert against it in debug mode (asserts are compiled out
  under `python -O`). `set()` also asserts that keys and values are `bytes`.
  Calling `apply()` reentrantly from inside another `apply()` on the same
  instance runs inline in the current transaction via a savepoint — it never
  deadlocks and never commits on its own.
- **NStore** — n-tuple stores (`hikv.nstore`) that auto-materialize every
  permutation as an index, so pattern queries with `Variable` in any position
  are a single prefix range scan. Index generation is exponential in `n`;
  `nstore_indices(n)` warns for `n > 8`.
- **BBH** — first-class 32-byte content-addressed hash type
  (Beyond Babel Hash), tying storage to bb.py's hash-of-logic identity.
  `BBH` accepts 32 bytes or a 64-char hex string and normalizes both to a
  lowercase hex string at construction, so the two forms compare equal and
  encode/decode roundtrips are identity.
- **Transactional API** — `hikv.apply(db, fn)` runs `fn` in a single
  transaction on a pooled connection: one commit on success, full rollback on
  error. The `fn` passed to `apply()` / `apply_async()` runs inside an open
  transaction on a worker thread, so it **must be synchronous and
  thread-safe**: an `async def` fn raises `TypeError`. Awaiting (or calling
  async code) from within a transaction is not safe — the transaction would
  be held open across event-loop suspensions — so async callers do
  `await hikv.apply_async(db, sync_fn)` instead; the async-ness belongs to the
  caller, never to the transaction body. Nested `@transactional` calls only
  use savepoints, so inner operations never commit on their own; passing a
  raw `HikvCnx` (e.g. `txn.cnx`) mid-transaction raises `ProgrammingError`
  instead of silently skipping the savepoint. `@hikv.transactional` itself is
  sync-only for the same reason. The nstore registry is in-memory only: the
  schema travels with the code, not the database file. The default idiom:
  write database functions as `@hikv.transactional`, then run them with
  `apply()` (or `apply_async()`).
- **Async support** — from `asyncio` code, call
  `hikv.apply_async(db, fn)`: an `async def` variant of `apply()` with
  identical transactional semantics that never blocks the event loop. `fn`
  must still be a plain synchronous, thread-safe function (async def raises
  `TypeError`); you await the *result* of the transaction, not the
  transaction itself.

## Install

```bash
uv add hikv        # or: pip install hikv
```

## Quickstart

```python
import hikv

db = hikv.new(db_path="demo.db", pool_size=2)

# The default idiom: write @transactional functions, then run them with
# apply() (or apply_async() below). Nested @transactional calls use
# savepoints and never commit on their own.
@hikv.transactional
def put(cnx, key, value):
    hikv.set(cnx, key, value)

@hikv.transactional
def get(cnx, key):
    return hikv.query(cnx, key)

hikv.apply(db, put, b"hello", b"world")
print(hikv.apply(db, get, b"hello"))  # b'world'

# n-tuple store with pattern queries
hikv.nstore(db, "knows", 2)

@hikv.transactional
def seed(cnx):
    hikv.nstore_add(cnx, "knows", ("alice", "bob"))
    hikv.nstore_add(cnx, "knows", ("bob", "charlie"))

hikv.apply(db, seed)

@hikv.transactional
def friends_of_alice(cnx):
    return hikv.nstore_query(cnx, "knows", ("alice", hikv.Variable("who")))

print(hikv.apply(db, friends_of_alice))  # [{'who': 'bob'}]

# ordered range scan over encoded keys
hikv.apply(db, put, b"k1", b"v1")
hikv.apply(db, put, b"k2", b"v2")

@hikv.transactional
def range_scan(cnx, lo, hi):
    return hikv.query(cnx, lo, hi)

print(hikv.apply(db, range_scan, b"k1", b"k3"))  # [(b'k1', b'v1'), (b'k2', b'v2')]

# async callers: await apply_async(db, sync_fn) — the event loop is never
# blocked, but fn itself stays synchronous (no await inside a transaction)
import asyncio

@hikv.transactional
def put_and_get(cnx, key, value):
    hikv.set(cnx, key, value)
    return hikv.query(cnx, key)

async def main():
    print(await hikv.apply_async(db, put_and_get, b"k", b"v"))  # b'v'

asyncio.run(main())
```

## API overview

| Function | Purpose |
|---|---|
| `new(db_path, pool_size, name)` | create a store with an initialized table |
| `apply(db, fn, readonly=False)` | run `fn(cnx)` on a pooled connection; `fn` must be sync and thread-safe (no async inside a transaction) |
| `apply_async(db, fn, readonly=False)` | async-caller variant: same semantics, never blocks the event loop; `fn` is still sync (`async def` raises `TypeError`) |
| `set` / `query` / `delete` / `count` / `bytes` | key-value operations (transactional) |
| `bytes_write` / `bytes_read` / `bytes_next` | order-preserving encoding |
| `nstore` / `nstore_add` / `nstore_ask` / `nstore_query` / `nstore_delete` / `nstore_count` / `nstore_bytes` | n-tuple stores |
| `transactional` | decorator: commit on success, rollback on error; sync functions only (`async def` raises `TypeError` — use `apply_async` for async code) |
| `BBH` / `Variable` / `NStore` / `Hikv` / `HikvCnx` / `HikvTxn` | core types |

## About savepoints

hikv uses SQLite `SAVEPOINT`s to make nested transactions safe. A
`@hikv.transactional` function called with a `HikvTxn` never commits on its
own: it opens a savepoint, releases it on success (the outer transaction
decides when to commit), and on failure rolls back *to* the savepoint —
undoing only that call's writes without aborting the outer transaction.

This is also how `apply()` / `apply_async()` guarantee atomicity: the whole
`fn` runs in a single transaction on a pooled connection (one `BEGIN`, one
commit on success, full rollback on error), and every nested
`@hikv.transactional` call inside it — including reentrant `apply()` /
`await apply_async()` calls from a worker — only ever uses savepoints. Savepoint
names are unique per call (`hikv_sp_N`), and writes are serialized through
the worker lock, so concurrent transactions never interfere.

You get the same semantics for free by composing `@hikv.transactional`
functions:

```python
@hikv.transactional
def set_key(cnx, key, value):
    hikv.set(cnx, key, value)

@hikv.transactional
def set_two(cnx):
    set_key(cnx, b"a", b"1")
    set_key(cnx, b"b", b"2")

@hikv.transactional
def failing_inner(cnx):
    set_key(cnx, b"c", b"3")
    raise ValueError("boom")

@hikv.transactional
def outer(cnx):
    set_two(cnx)
    try:
        failing_inner(cnx)
    except ValueError:
        pass
    return hikv.query(cnx, b"c")  # None: inner savepoint rolled back

hikv.apply(db, outer)
# b"a" and b"b" are committed with the outer transaction;
# b"c" was rolled back with its own savepoint
```

One caveat: passing a raw `HikvCnx` (e.g. `txn.cnx`) to a `@hikv.transactional`
function mid-transaction raises `ProgrammingError`, because that path would
skip the savepoint and could leave partial writes behind — always pass the
`HikvTxn` handle.

For the same reason, **async code must not run inside a transaction**. A
function passed to `apply()` / `apply_async()` executes inside an open
transaction (between `BEGIN` and the savepoints/commit) on a worker
thread; it must be synchronous and thread-safe. Awaiting inside it is not
safe — at best the transaction is held open across event-loop suspensions,
at worst the awaited code deadlocks waiting for the only worker. `async def`
functions passed to `apply()` / `apply_async()` / `@hikv.transactional`
raise `TypeError`. Async callers use `await hikv.apply_async(db, sync_fn)`.

## Development

```bash
uv sync          # install dev dependencies (pytest)
uv run pytest    # run the test suite (tests.py)
```

CI (GitHub Actions) runs `uv run pytest` on Python 3.9–3.14 plus the
free-threaded 3.14t/3.15t builds on every push and pull request to `main`.

## License

[CC0 1.0 Universal](LICENSE) — public domain dedication.
