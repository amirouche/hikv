# AGENTS.md — working conventions for hikv

Single-file library: `hikv.py` (the module), `tests.py` (the test suite).
Python >= 3.9 (`pyproject.toml` / ruff `target-version = "py39"`).

## Development commands

```bash
uv sync          # install dev dependencies (pytest, ruff, ty, pytest-cov)
make check       # ruff + ty + pytest
uv run pytest    # just the test suite (tests.py)
```

## Commits: conventional commits

- Format: `<type>: <subject>` — lowercase, imperative, no trailing period.
  e.g. `fix: guard HikvTxn.sqlite against transaction-control SQL`
- Types in use here: `feat:`, `fix:`, `tests:`, `docs:`, `ci:`, `refactor:`,
  `perf:`, `chore:`.
- Keep commits small and single-purpose. A bug fix and its regression test
  are separate commits: `tests:` first, then `fix:` (see below).

## Fixes: red test first

When fixing a bug:

1. Add a failing test to `tests.py` and commit it (`tests: ...`).
2. Run it and confirm it fails (red): `uv run pytest -k <test_name>`.
3. Implement the fix in `hikv.py`, commit (`fix: ...`).
4. Re-run the test (green), then `make check` so ruff, ty and the full
   suite all pass.

Never land a fix without its red test in history.

## Code style: function-based Python, naming scheme

- Functions, not classes, except the core data types (`Hikv`, `HikvCnx`,
  `HikvTxn`, `NStore`, `BBH`, `Variable`, exceptions). Operations are plain
  functions taking the handle as first argument: `set(txn, key, value)`,
  `nstore_query(txn, name, pattern)`, `apply(db, fn, ...)`.
- Name functions `<type>_<name>_<verb>[_<complement_as_necessary>]`, e.g.
  `bytes_write`, `bytes_read`, `bytes_next`, `nstore_add`, `nstore_query`,
  `pool_size_default`, `apply`, `new`.
- Internal helpers get a leading underscore: `_bytes_write_one`,
  `_nstore_permute`, `_apply_submit`, `_hikv_worker`.
- Tests are named `test_<type>_<name>_<verb>[_<complement>]`, e.g.
  `test_bytes_write_read_roundtrip`, `test_apply_is_atomic_on_exception`.
- Keep type hints (checked with `ty`); assert argument types at the
  boundary where the API contract requires it.

## Git: no push without notice

- Never run `git push` — including tags, which trigger the PyPI publish
  workflow — without telling the user first and getting an explicit go-ahead.
- Local commits are fine and expected; pushing is not.
