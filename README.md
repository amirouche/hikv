# hikv

![hikv](logo.svg)

An ordered key-value store on SQLite, in a single file with zero dependencies.

`hikv` provides a thread-safe, order-preserving key-value store with a
connection pool, plus n-tuple stores with pattern matching — extracted from
the [Beyond Babel](https://github.com/amirouche/bb.py) (`bb.py`) project.

[![Tests](https://github.com/amirouche/hikv/actions/workflows/test.yml/badge.svg)](https://github.com/amirouche/hikv/actions/workflows/test.yml)

> **Experimental**: research software under active development. No backward
> compatibility guarantees until v1.

## Features

- **Ordered keys** — keys are encoded so that byte-wise (lexicographic) order
  matches value order across types: `None`, bools, ints, floats, strings,
  bytes, UUIDs, BBH hashes, and nested tuples (`hikv.bytes_write` /
  `hikv.bytes_read`). Range scans and prefix queries come for free.
- **SQLite storage, pooled access** — one connection per worker thread, WAL
  mode, writes serialized through a lock so SQLite's single-writer constraint
  is respected while reads stay concurrent.
- **NStore** — n-tuple stores (`hikv.nstore`) that auto-materialize every
  permutation as an index, so pattern queries with `Variable` in any position
  are a single prefix range scan.
- **BBH** — first-class 32-byte content-addressed hash type
  (Beyond Babel Hash), tying storage to bb.py's hash-of-logic identity.
- **Transactional API** — `@hikv.transactional` gives commit/rollback with
  clean nesting; `hikv.apply(db, fn)` runs `fn` on a pooled connection.

## Install

```bash
uv add hikv        # or: pip install hikv
```

## Quickstart

```python
import hikv

db = hikv.new(db_path="demo.db", pool_size=2)

# key-value
hikv.apply(db, lambda cnx: hikv.set(cnx, b"hello", b"world"))
print(hikv.apply(db, lambda cnx: hikv.query(cnx, b"hello")))  # b'world'

# n-tuple store with pattern queries
hikv.nstore(db, "knows", 2)

def seed(cnx):
    hikv.nstore_add(cnx, "knows", ("alice", "bob"))
    hikv.nstore_add(cnx, "knows", ("bob", "charlie"))

hikv.apply(db, seed)

def friends_of_alice(cnx):
    return hikv.nstore_query(cnx, "knows", ("alice", hikv.Variable("who")))

print(hikv.apply(db, friends_of_alice))  # [{'who': 'bob'}]

# ordered range scan over encoded keys
hikv.apply(db, lambda cnx: hikv.set(cnx, b"k1", b"v1"))
hikv.apply(db, lambda cnx: hikv.set(cnx, b"k2", b"v2"))
rows = hikv.apply(db, lambda cnx: hikv.query(cnx, b"k1", b"k3"))
print(rows)  # [(b'k1', b'v1'), (b'k2', b'v2')]
```

## API overview

| Function | Purpose |
|---|---|
| `new(db_path, pool_size, name)` | create a store with an initialized table |
| `apply(db, fn, readonly=False)` | run `fn(cnx)` on a pooled connection |
| `set` / `query` / `delete` / `count` / `bytes` | key-value operations (transactional) |
| `bytes_write` / `bytes_read` / `bytes_next` | order-preserving encoding |
| `nstore` / `nstore_add` / `nstore_ask` / `nstore_query` / `nstore_delete` / `nstore_count` / `nstore_bytes` | n-tuple stores |
| `transactional` | decorator: commit on success, rollback on error |
| `BBH` / `Variable` / `NStore` / `Hikv` / `HikvCnx` / `HikvTxn` | core types |

## Development

```bash
uv sync          # install dev dependencies (pytest)
uv run pytest    # run the test suite (tests.py)
```

CI (GitHub Actions) runs `uv run pytest` on Python 3.9–3.14 plus the
free-threaded 3.14t/3.15t builds on every push and pull request to `main`.

## License

[CC0 1.0 Universal](LICENSE) — public domain dedication.
