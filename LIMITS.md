# Limits and caveats

`hikv` is experimental research software (no backward-compatibility
guarantees until v1). This document collects the sharp edges and deliberate
limitations. See `README.md` for the feature overview.

## Key encoding and ordering

- **Types never interleave.** Every value is prefixed with a type marker
  byte, so byte-wise (lexicographic) key order is: `None` < `bytes` <
  `str` < nested `tuple`/`list` < negative `int`s < `0` < positive `int`s <
  `float`s < `False` < `True` < `UUID` < `BBH`. In particular **ints and
  floats are sorted separately**: `1` (int) and `1.0` (float) are different
  types and never interleave, and neither do bools with ints (`True` is
  not `1`). Keep key positions homogeneous if you range-scan over them.
- **Ints are bounded**: only `[-(2**64 - 1), 2**64 - 1]` is encodable;
  anything larger raises `ValueError`. Python's arbitrary-precision ints
  beyond that range are not supported.
- **`-0.0` vs `0.0`**: they compare equal in Python but encode to different
  bytes, with `-0.0` sorting just below `0.0`. A range scan starting at
  `bytes_write((0.0,))` therefore excludes `bytes_write((-0.0,))` even
  though `-0.0 >= 0.0` in Python.
- **`NaN`** encodes deterministically (per bit pattern) and sorts above
  `+inf`, but `NaN != NaN` in Python — don't rely on NaN keys for lookups.
- **`UUID` order is `.bytes` lexicographic order**, which matches time order
  for ULID-style (v7) UUIDs but not for v1 UUIDs.
- **`list` values (including the top-level argument of `bytes_write`) are
  accepted but decode as `tuple`** — the element type is not preserved.
- **`Variable` cannot be encoded** as a key (`ValueError`); bind it first.

## Storage and lifecycle

- **One `Hikv` instance per database file, per process.** The guard is an
  in-process registry keyed by resolved path — two *processes* can open the
  same file simultaneously (SQLite file locking still protects integrity,
  with the default 5 s busy timeout). `":memory:"` is rejected: each pooled
  connection would get its own private database.
- **`close()` is terminal.** `apply()` on a closed instance raises
  `ProgrammingError`; reopen with a fresh `new()`. Closed instances are kept
  in a module-level registry (so their `id()` is never recycled), which means
  long-running processes that open/close many databases will accumulate one
  small entry per closed instance.
- **`close()` joins workers with a 5 s timeout.** A task still running
  longer than that may outlive the `close()` call; no new tasks are accepted
  after close, and the file stays reserved (a fresh `new()` on the same path
  raises `ProgrammingError`) until every worker has exited, so a slow task
  can never share the file with a new instance.
- **Table name** must be a valid non-keyword identifier; it is interpolated
  into SQL unquoted (validated, not quoted). `CREATE TABLE IF NOT EXISTS`
  does not check an existing table's schema — reusing a file whose table
  was created with a different schema is not detected.
- **`apply()` waits on its worker without a timeout.** Workers guard against
  exceptions so a result is always delivered, but anything that kills a
  worker thread outright (e.g. `os._exit`, a native crash) would hang the
  caller.

## Transactions and concurrency

- **`fn` passed to `apply()`/`apply_async()` must be synchronous.** It runs
  inside an open transaction on a worker thread; `async def` raises
  `TypeError`. Awaiting inside a transaction is unsafe (the transaction would
  be held open across event-loop suspensions) — use
  `await hikv.apply_async(db, sync_fn)` from async callers.
- **Writes are serialized through a single lock** (one write transaction at
  a time); `readonly=True` applies skip the lock and run concurrently with
  each other and with a writer (WAL mode).
- **`readonly` and the type checks on `set()`/`delete()`/`bytes_write()` are
  `assert`s — they are compiled out under `python -O`.** Under `-O`, a
  readonly apply can write, non-`bytes` keys/values are accepted and
  stored with SQLite's own type affinity (TEXT/INTEGER), which breaks BLOB
  ordering in range scans, and `bytes_write(b"ab")` silently encodes as
  `(97, 98)`. Run production code without `-O`, or validate
  inputs yourself.
- **Range reads materialize.** `query()`, `nstore_query()` return the full
  result as a Python list; only `count()`/`bytes()` aggregate in SQL. Large
  scans use proportionally large memory.

## NStore (n-tuple stores)

- **Write amplification is exponential in `n`.** Every tuple is stored once
  per index, and the number of indices is the central binomial coefficient
  `C(n, n//2)` (n=8 already means 70 copies per tuple). `n > 8` emits a
  `RuntimeWarning` because index generation and its coverage verification
  are exponential in `n` (cached per `n` at runtime).
- **The nstore registry is in-memory only.** Reopening a database file with
  a fresh `new()` does not restore registered nstores (the tuples
  themselves survive); re-register with `hikv.nstore(db, name, n)`.
- **Foreign keys under an nstore prefix are partially visible.**
  `nstore_count()`/`nstore_bytes()` count every raw key in the byte range,
  and `nstore_query()`/`nstore_ask()` see raw `set()` keys that decode to
  the right arity under the nstore's prefix+subspace. Don't mix raw keys
  with nstore prefixes.
- **Variable identity is by name**: the same `Variable("x")` used at several
  positions of a pattern (or across patterns) binds to a single value — a
  tuple only matches if all those positions hold that same value.
