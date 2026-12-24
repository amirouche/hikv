#!/usr/bin/env python3
"""
Hikv Storage Primitives

Hikv is a storage layer for bb.py that implements an ordered key-value store using SQLite. It provides thread-safe access to the database through a connection pool, ensuring efficient concurrency while respecting SQLite's single-writer constraint.
"""

import asyncio
import inspect
import itertools
import os
import queue
import re
import sqlite3
import struct
import threading
import uuid
import warnings
from collections import namedtuple
from functools import lru_cache, wraps
from typing import (
    Any,
    Callable,
    Dict,
    List,
    Optional,
    Tuple,
    TypeVar,
    Union,
    cast,
)

# Type variable for function return types
T = TypeVar("T")

# Store builtin bytes and set to avoid naming conflicts
_builtin_bytes = bytes
_builtin_set = set


class HikvException(Exception):
    """Base class for all hikv errors."""


class ProgrammingError(HikvException):
    """Raised for invalid hikv usage, e.g. pool_size < 1 or a second instance
    on an already-open database file."""


# Live Hikv instances by resolved database path: only one instance may have
# a given database file open at a time, so the worker lock is authoritative
_open_dbs: Dict[str, "Hikv"] = {}
_open_dbs_lock = threading.Lock()

# Closed Hikv instances, keyed by id(): a strong reference is kept so the id
# is never recycled while the entry exists. apply() on a closed instance
# raises ProgrammingError instead of resurrecting worker threads.
_closed_dbs: Dict[int, "Hikv"] = {}
# Serializes apply()'s closed-check + task enqueue against close()'s
# closed-marking + sentinel enqueue, so a task is never queued behind a
# shutdown sentinel (which would hang apply() forever).
_lifecycle_lock = threading.Lock()

# How long close() waits for each worker thread to finish its current task
_CLOSE_JOIN_TIMEOUT = 5.0

# SQLite keywords (https://sqlite.org/lang_keywords.html); table names that
# are keywords are rejected because they are interpolated into SQL unquoted.
_SQLITE_KEYWORDS = frozenset("""
ABORT ACTION ADD AFTER ALL ALTER ALWAYS ANALYZE AND AS ASC ATTACH
AUTOINCREMENT BEFORE BEGIN BETWEEN BY CASCADE CASE CAST CHECK COLLATE
COLUMN COMMIT CONFLICT CONSTRAINT CREATE CROSS CURRENT CURRENT_DATE
CURRENT_TIME CURRENT_TIMESTAMP DATABASE DEFAULT DEFERRABLE DEFERRED DELETE
DESC DETACH DISTINCT DO DROP EACH ELSE END ESCAPE EXCEPT EXCLUDE EXCLUSIVE
EXISTS EXPLAIN FAIL FILTER FIRST FOLLOWING FOR FOREIGN FROM FULL GENERATED
GLOB GROUP GROUPS HAVING IF IGNORE IMMEDIATE IN INDEX INDEXED INITIALLY
INNER INSERT INSTEAD INTERSECT INTO IS ISNULL JOIN KEY LAST LEFT LIKE LIMIT
MATCH MATERIALIZED NATURAL NO NOT NOTHING NOTNULL NULL NULLS OF OFFSET ON
OR ORDER OTHERS OUTER OVER PARTITION PLAN PRAGMA PRECEDING PRIMARY QUERY
RAISE RANGE RECURSIVE REFERENCES REGEXP REINDEX RELEASE RENAME REPLACE
RESTRICT RETURNING RIGHT ROLLBACK ROW ROWS SAVEPOINT SCHEMA SELECT SET TABLE
TEMP TEMPORARY THEN TIES TO TRANSACTION TRIGGER UNBOUNDED UNION UNIQUE
UPDATE USING VACUUM VALUES VIEW VIRTUAL WHEN WHERE WINDOW WITH WITHOUT
""".split())

# Default constants
DEFAULT_DB_PATH = "hikv.db"
POOL_SIZE_DEFAULT = 4


def pool_size_default() -> int:
    """Calculate the default pool size based on available CPU cores.

    Returns:
        int: Default pool size (2 * CPU count, or 4 if CPU count is not available)
    """
    count = os.cpu_count()
    return count * 2 if count else POOL_SIZE_DEFAULT


# Order-preserving encoding constants
_HIKV_BYTE_NULL = 0x00
_HIKV_BYTE_BYTES = 0x01
_HIKV_BYTE_STRING = 0x02
_HIKV_BYTE_NESTED = 0x03
# Numeric and boolean markers are ordered so that, within each type,
# byte-wise order matches value order: negatives < zero < positives,
# floats after ints, False before True. Types are ordered by marker byte;
# bools are a separate type from ints and never interleave with them.
_HIKV_BYTE_INT_NEG = 0x04
_HIKV_BYTE_INT_ZERO = 0x05
_HIKV_BYTE_INT_POS = 0x06
_HIKV_BYTE_FLOAT = 0x07
_HIKV_BYTE_FALSE = 0x08
_HIKV_BYTE_TRUE = 0x09
_HIKV_BYTE_UUID = 0x0A
_HIKV_BYTE_BBH = 0x0B


_HEX_DIGITS = frozenset("0123456789abcdef")


# BBH (Beyond Babel Hash) type for content-addressed references
class BBH(namedtuple("BBH", ["value"])):
    """32-byte content-addressed hash, canonically stored as a lowercase hex string.

    Bytes (exactly 32) and hex strings (exactly 64 chars) are both accepted at
    construction and normalized to the hex form, so ``BBH(b"...") == BBH("...")``
    and ``bytes_read(bytes_write((bbh,))) == (bbh,)``.
    """

    __slots__ = ()

    def __new__(cls, value):
        if isinstance(value, _builtin_bytes):
            if len(value) != 32:
                raise ValueError(
                    f"BBH bytes must be exactly 32 bytes, got {len(value)}"
                )
            value = value.hex()
        elif isinstance(value, str):
            value = value.lower()
            # every character must be a hex digit: bytes.fromhex() ignores
            # whitespace, so a 64-char string with spaces would pass a plain
            # fromhex() check yet decode to fewer than 32 bytes
            if len(value) != 64 or not _HEX_DIGITS.issuperset(value):
                raise ValueError(
                    "BBH hex string must be exactly 64 hexadecimal characters, "
                    f"got {value!r}"
                )
        else:
            raise ValueError(
                f"BBH value must be bytes or hex string, got {type(value)}"
            )
        return super().__new__(cls, value)

# Variable type for pattern matching
Variable = namedtuple("Variable", ["name"])

# NStore type
NStore = namedtuple("NStore", ["prefix", "n", "indices", "name"])


def _bytes_write_one(value: Any, nested: bool = False) -> bytes:
    """Encode a single value to bytes with order preservation."""
    if value is None:
        return _builtin_bytes(
            [_HIKV_BYTE_NULL, 0xFF] if nested else [_HIKV_BYTE_NULL]
        )
    elif isinstance(value, bool):
        return _builtin_bytes([_HIKV_BYTE_TRUE if value else _HIKV_BYTE_FALSE])
    elif isinstance(value, _builtin_bytes):
        return (
            _builtin_bytes([_HIKV_BYTE_BYTES])
            + value.replace(b"\x00", b"\x00\xff")
            + b"\x00"
        )
    elif isinstance(value, str):
        return (
            _builtin_bytes([_HIKV_BYTE_STRING])
            + value.encode("utf-8").replace(b"\x00", b"\x00\xff")
            + b"\x00"
        )
    elif isinstance(value, int):
        # bool is handled above, so this is a plain int; floats (including
        # 0.0) must reach the float branch below to keep their type
        if value == 0:
            return _builtin_bytes([_HIKV_BYTE_INT_ZERO])
        elif value > 0:
            if value > 0xFFFFFFFFFFFFFFFF:
                raise ValueError(f"integer too large to encode: {value}")
            return _builtin_bytes([_HIKV_BYTE_INT_POS]) + struct.pack(">Q", value)
        else:
            if value < -(0xFFFFFFFFFFFFFFFF):
                raise ValueError(f"integer too small to encode: {value}")
            return _builtin_bytes([_HIKV_BYTE_INT_NEG]) + struct.pack(
                ">Q", (1 << 64) - 1 + value
            )
    elif isinstance(value, float):
        bits = struct.pack(">d", value)
        # Flip sign bit, or flip all bits if negative
        if bits[0] & 0x80:
            bits = _builtin_bytes(b ^ 0xFF for b in bits)
        else:
            bits = _builtin_bytes([bits[0] ^ 0x80]) + bits[1:]
        return _builtin_bytes([_HIKV_BYTE_FLOAT]) + bits
    elif isinstance(value, uuid.UUID):
        # UUIDs are stored as 16 bytes (128 bits)
        # UUID.bytes maintains lexicographic ordering for ULIDs
        return _builtin_bytes([_HIKV_BYTE_UUID]) + value.bytes
    elif isinstance(value, BBH):
        # BBH stores a SHA256 hash (32 bytes)
        # value can be bytes or hex string
        if isinstance(value.value, _builtin_bytes):
            if len(value.value) != 32:
                raise ValueError(
                    f"BBH bytes must be exactly 32 bytes, got {len(value.value)}"
                )
            return _builtin_bytes([_HIKV_BYTE_BBH]) + value.value
        elif isinstance(value.value, str):
            # re-validate here: BBH._make() bypasses __new__; the hex-digit
            # check also guarantees the decoded payload is exactly 32 bytes
            v = value.value.lower()
            if len(v) != 64 or not _HEX_DIGITS.issuperset(v):
                raise ValueError(
                    "BBH hex string must be exactly 64 hexadecimal characters, "
                    f"got {value.value!r}"
                )
            return _builtin_bytes([_HIKV_BYTE_BBH]) + _builtin_bytes.fromhex(v)
        else:
            raise ValueError(
                f"BBH value must be bytes or hex string, got {type(value.value)}"
            )
    elif isinstance(value, Variable):
        # Variable is a namedtuple (a tuple subclass); without this check it
        # would silently encode as a nested tuple instead of failing
        raise ValueError("Variable cannot be encoded as a key; bind it first")
    elif isinstance(value, (tuple, list)):
        return (
            _builtin_bytes([_HIKV_BYTE_NESTED])
            + b"".join(_bytes_write_one(v, True) for v in value)
            + _builtin_bytes([0x00])
        )
    else:
        raise ValueError(f"Unsupported type for encoding: {type(value)}")


def _bytes_read_one(data: bytes, pos: int = 0) -> Tuple[Any, int]:
    """Decode a single value from bytes."""
    code = data[pos]
    if code == _HIKV_BYTE_NULL:
        return (None, pos + 1)
    elif code == _HIKV_BYTE_BYTES:
        end = pos + 1
        while end < len(data):
            if data[end] == 0x00 and (end + 1 >= len(data) or data[end + 1] != 0xFF):
                break
            end += 1 if data[end] != 0x00 else 2
        return (data[pos + 1 : end].replace(b"\x00\xff", b"\x00"), end + 1)
    elif code == _HIKV_BYTE_STRING:
        end = pos + 1
        while end < len(data):
            if data[end] == 0x00 and (end + 1 >= len(data) or data[end + 1] != 0xFF):
                break
            end += 1 if data[end] != 0x00 else 2
        return (
            data[pos + 1 : end].replace(b"\x00\xff", b"\x00").decode("utf-8"),
            end + 1,
        )
    elif code == _HIKV_BYTE_INT_ZERO:
        return (0, pos + 1)
    elif code == _HIKV_BYTE_INT_POS:
        return (struct.unpack(">Q", data[pos + 1 : pos + 9])[0], pos + 9)
    elif code == _HIKV_BYTE_INT_NEG:
        val = struct.unpack(">Q", data[pos + 1 : pos + 9])[0]
        return (val - ((1 << 64) - 1), pos + 9)
    elif code == _HIKV_BYTE_FLOAT:
        bits = bytearray(data[pos + 1 : pos + 9])
        if bits[0] & 0x80:
            bits[0] ^= 0x80
        else:
            bits = _builtin_bytes(b ^ 0xFF for b in bits)
        return (struct.unpack(">d", _builtin_bytes(bits))[0], pos + 9)
    elif code == _HIKV_BYTE_TRUE:
        return (True, pos + 1)
    elif code == _HIKV_BYTE_FALSE:
        return (False, pos + 1)
    elif code == _HIKV_BYTE_UUID:
        # UUIDs are stored as 16 bytes (128 bits)
        return (uuid.UUID(bytes=data[pos + 1 : pos + 17]), pos + 17)
    elif code == _HIKV_BYTE_BBH:
        # BBH stores a SHA256 hash (32 bytes)
        # Return as hex string for easier use
        hash_bytes = data[pos + 1 : pos + 33]
        return (BBH(hash_bytes.hex()), pos + 33)
    elif code == _HIKV_BYTE_NESTED:
        result = []
        pos += 1
        while pos < len(data):
            if data[pos] == 0x00:
                if pos + 1 < len(data) and data[pos + 1] == 0xFF:
                    result.append(None)
                    pos += 2
                else:
                    break
            else:
                val, pos = _bytes_read_one(data, pos)
                result.append(val)
        return (tuple(result), pos + 1)
    else:
        raise ValueError(f"Unknown encode type code: {code}")


def bytes_write(items: Union[Tuple, List]) -> bytes:
    """Encode a tuple (or list) to bytes with order preservation.

    ``items`` must be a tuple or list; the assert is compiled out under
    python -O. A list encodes the same as the equivalent tuple.
    """
    assert isinstance(items, (tuple, list)), (
        f"items must be a tuple or list, got {type(items)}"
    )
    return b"".join(_bytes_write_one(item) for item in items)


def bytes_read(data: bytes) -> Tuple:
    """Decode bytes back to tuple."""
    result = []
    pos = 0
    while pos < len(data):
        val, pos = _bytes_read_one(data, pos)
        result.append(val)
    return tuple(result)


def bytes_next(data: _builtin_bytes) -> Optional[_builtin_bytes]:
    """Compute next byte sequence for exclusive upper bound in range queries.

    Returns the smallest byte string greater than every string with prefix
    ``data``, or None when no such string exists (empty input, or all 0xFF).
    """
    if not data:
        # The empty prefix matches every byte string; no finite successor
        return None

    # Find rightmost byte that's not 0xFF
    for i in range(len(data) - 1, -1, -1):
        if data[i] != 0xFF:
            # Increment this byte and truncate everything after
            return data[:i] + _builtin_bytes([data[i] + 1])

    # All bytes are 0xFF, no successor exists
    return None


# Hikv namedtuple to hold configuration and state
Hikv = namedtuple(
    "Hikv",
    [
        "db_path",
        "pool_size",
        "worker_queue",
        "worker_threads",
        "worker_lock",
        "subspace",
        "name",
    ],
    defaults=["kv_store"],
)

# Connection and transaction types
HikvCnx = namedtuple("HikvCnx", ["hikv", "sqlite"])


# Statements that would break hikv's transaction/locking guarantees if user
# code ran them on the exposed connection mid-transaction
_FORBIDDEN_SQL = re.compile(
    r"(?:^|;)\s*(BEGIN|COMMIT|ROLLBACK|END|SAVEPOINT|RELEASE|ATTACH|DETACH|VACUUM)\b",
    re.IGNORECASE,
)
_FORBIDDEN_PRAGMA = re.compile(
    r"(?:^|;)\s*PRAGMA\s+(journal_mode|locking_mode)\b", re.IGNORECASE
)


class _GuardedSqlite:
    """Wrapper around the sqlite3.Connection exposed to user functions via
    HikvTxn.sqlite: delegates everything, but refuses transaction-control
    statements, so user code cannot commit or roll back mid-transaction or
    switch journal/locking mode behind hikv's back. Internal hikv code uses
    the raw connection via txn.cnx.sqlite."""

    def __init__(self, sqlite):
        self._sqlite = sqlite

    def _check(self, sql: str) -> None:
        if _FORBIDDEN_SQL.search(sql) or _FORBIDDEN_PRAGMA.search(sql):
            raise ProgrammingError(
                "transaction control is managed by hikv; refusing to execute: "
                + sql.strip().splitlines()[0][:80]
            )

    def execute(self, sql, *args, **kwargs):
        self._check(sql)
        return self._sqlite.execute(sql, *args, **kwargs)

    def executescript(self, sql, *args, **kwargs):
        self._check(sql)
        return self._sqlite.executescript(sql, *args, **kwargs)

    def __getattr__(self, name):
        return getattr(self._sqlite, name)


class HikvTxn(namedtuple("HikvTxn", ["cnx", "readonly"])):
    """A transaction handle.

    ``readonly`` is True when the transaction was opened by
    ``apply(..., readonly=True)``; write operations assert against it
    (asserts are compiled out under ``python -O``).

    Exposes the underlying connection's attributes so it can be used
    interchangeably with HikvCnx by user functions. ``sqlite`` is a guarded
    view (_GuardedSqlite): transaction-control statements (COMMIT, SAVEPOINT,
    journal_mode changes, ...) are refused so user code cannot break the
    transaction hikv is running. ``cnx`` is internal — hikv code uses it to
    reach the raw connection.
    """

    __slots__ = ()

    def __new__(cls, cnx, readonly=False):
        return super().__new__(cls, cnx, readonly)

    @property
    def hikv(self):
        return self.cnx.hikv

    @property
    def sqlite(self):
        return _GuardedSqlite(self.cnx.sqlite)


_hikv_savepoint_ids = itertools.count()

# thread ident -> HikvTxn of hikv worker threads (the txn carries the current
# task's readonly flag), so a reentrant apply() from inside a worker can run
# inline on the worker's own connection instead of deadlocking on the
# non-reentrant worker lock
_worker_connections: Dict[int, HikvTxn] = {}
_worker_connections_lock = threading.Lock()


def transactional(func):
    """Decorator that provides transactional behavior for database operations.

    Sync functions only: ``async def`` is rejected on purpose. Awaiting inside
    a transaction would let a savepoint span event-loop suspensions (the
    transaction could be held open across arbitrary async work, interleaving
    with other tasks on the same connection), so async user code must go
    through ``apply_async`` instead.

    The decorator supports two modes of operation:
    1. When called with a HikvCnx: begins a transaction if none is active,
       executes the function, then commits on success or rolls back on
       failure. Nested transactional calls never commit on their own.
    2. When called with a HikvTxn: nests inside the surrounding transaction
       using a SAVEPOINT. On success the savepoint is released (no commit);
       on failure the savepoint is rolled back, undoing this call's writes
       without aborting the outer transaction.
    3. When called with unsupported types: Raises NotImplementedError.

    Args:
        func: The function to wrap with transactional behavior.

    Returns:
        A wrapped function that provides transactional behavior.
    """
    if inspect.iscoroutinefunction(func):
        raise TypeError(
            "transactional does not support async def functions: awaiting inside "
            "a transaction would let a savepoint span event-loop suspensions; use "
            "apply_async(db, fn) for async user code instead"
        )

    @wraps(func)
    def wrapper(something, *args, **kwargs):
        if isinstance(something, HikvCnx):
            cnx = something
            if cnx.sqlite.in_transaction:
                raise ProgrammingError(
                    "passing a raw HikvCnx inside an active transaction is not "
                    "supported (it would skip the savepoint and let an inner "
                    "failure leave partial writes); pass the HikvTxn handle instead"
                )
            outer = True
            cnx.sqlite.execute("BEGIN")
            try:
                out = func(HikvTxn(cnx), *args, **kwargs)
                if outer:
                    cnx.sqlite.commit()
            except BaseException:
                if outer:
                    try:
                        cnx.sqlite.rollback()
                    except Exception:
                        pass
                raise
            return out
        elif isinstance(something, HikvTxn):
            cnx = something.cnx
            savepoint = "hikv_sp_%d" % next(_hikv_savepoint_ids)
            cnx.sqlite.execute("SAVEPOINT %s" % savepoint)
            try:
                out = func(something, *args, **kwargs)
            except BaseException:
                cnx.sqlite.execute("ROLLBACK TO %s" % savepoint)
                cnx.sqlite.execute("RELEASE %s" % savepoint)
                raise
            cnx.sqlite.execute("RELEASE %s" % savepoint)
            return out
        else:
            msg = "transactional does not support unexpected: {}".format(
                type(something)
            )
            raise NotImplementedError(msg)

    return wrapper


@transactional
def nstore_add(txn, name: str, items: Tuple) -> None:
    """Add a tuple to the nstore."""
    nstore = _nstore_get(txn.cnx.hikv, name)
    assert len(items) == nstore.n, f"Expected {nstore.n} items, got {len(items)}"

    # Add to all permuted indices
    for subspace, index in enumerate(nstore.indices):
        permuted = _nstore_permute(items, index)
        key = bytes_write(nstore.prefix + (subspace,) + permuted)
        set(txn, key, b"\x01")


def _nstore_indices_verify_coverage(indices: List[List[int]], n: int) -> bool:
    """Verify that indices cover all possible query patterns."""
    tab = list(range(n))
    for r in range(1, n + 1):
        for combination in itertools.combinations(tab, r):
            covered = False
            for index in indices:
                for perm in itertools.permutations(combination):
                    if len(perm) <= len(index):
                        if all(a == b for a, b in zip(perm, index)):
                            covered = True
                            break
                if covered:
                    break
            if not covered:
                return False
    return True


@lru_cache(maxsize=None)
def _nstore_indices_cached(n: int) -> Tuple[Tuple[int, ...], ...]:
    """Compute the permutation indices for n, cached at runtime."""
    if n > 8:
        # C(n, n//2) indices are generated and coverage is verified by
        # enumerating every combination and permutation: exponential in n.
        warnings.warn(
            f"nstore with n={n} needs C(n, n//2) permutation indices and an "
            "exponential coverage check; this may take a long time and each "
            "tuple is stored once per index",
            RuntimeWarning,
            stacklevel=2,
        )
    tab = list(range(n))
    cx = list(itertools.combinations(tab, n // 2))
    out: List[List[int]] = []

    for combo in cx:
        L = [(i, i in combo) for i in tab]
        a, b = [], []

        while True:
            # Find swap pair (inline findij logic)
            found = False
            for idx in range(len(L) - 1):
                if L[idx][1] is False and L[idx + 1][1] is True:
                    remaining = L[:idx] + L[idx + 2 :]
                    i, j = L[idx][0], L[idx + 1][0]
                    L = remaining
                    a.append(j)
                    b.append(i)
                    found = True
                    break

            if not found:
                out.append(list(reversed(a)) + [x[0] for x in L] + list(reversed(b)))
                break

    out.sort()

    # Verify coverage
    assert _nstore_indices_verify_coverage(out, n), (
        "Generated indices do not cover all combinations"
    )

    return tuple(tuple(index) for index in out)


def nstore_indices(n: int) -> List[List[int]]:
    """Compute minimal set of permutation indices for n-tuple store.

    This function implements an algorithm based on Dilworth's theorem to determine
    the minimal number of permutation indices needed to enable efficient single-hop
    queries for any query pattern in an n-tuple store.

    Mathematical Foundation:
        - Based on covering the boolean lattice by the minimal number of maximal chains
        - By Dilworth's theorem, this minimal number equals the cardinality of the maximal
          antichain in the boolean lattice, which is the central binomial coefficient C(n, n//2)
        - For n=3: C(3,1) = 3 indices needed
        - For n=4: C(4,2) = 6 indices needed
        - For n=5: C(5,2) = 10 indices needed

    Args:
        n: Number of elements in tuples

    Returns:
        List of exactly C(n, n//2) index permutations in lexicographic order,
        computed once per n and cached at runtime

    Examples:
        >>> nstore_indices(3)  # C(3, 1) = 3 indices
        [[0, 1, 2], [1, 2, 0], [2, 0, 1]]
        >>> nstore_indices(4)  # C(4, 2) = 6 indices
        [[0, 1, 2, 3], [1, 2, 3, 0], [2, 0, 3, 1], [3, 0, 1, 2], [3, 1, 2, 0], [3, 2, 0, 1]]
    """
    return [list(index) for index in _nstore_indices_cached(n)]


# NStore functions


def _nstore_create(prefix: Tuple, n: int, name: str) -> NStore:
    """Create an NStore instance.

    This function maintains backward compatibility with the old API while supporting
    the new subspace-based approach.

    Args:
        prefix: Tuple prefix for this nstore
        n: Number of elements in tuples
        name: Name for this nstore instance

    Returns:
        NStore instance with the specified configuration
    """
    indices = nstore_indices(n)
    return NStore(prefix=prefix, n=n, indices=indices, name=name)


def nstore_new(name: str, prefix: Tuple, n: int) -> NStore:
    """Create a new NStore instance with subspace-based configuration.

    This function creates an NStore that can be looked up by name in the Hikv
    configuration, allowing for more flexible nstore management.

    Args:
        name: Unique name for this nstore instance
        prefix: Tuple prefix for this nstore
        n: Number of elements in tuples

    Returns:
        NStore instance with the specified configuration
    """
    indices = nstore_indices(n)
    return NStore(prefix=prefix, n=n, indices=indices, name=name)


def nstore(hikv: Hikv, name: str, n: int) -> NStore:
    """Create and register a new NStore with inferred prefix (name,).

    This is a convenience function that creates an NStore with a prefix of (name,)
    and automatically registers it in the Hikv subspace.

    The registry is intentionally in-memory only: the nstore schema travels
    with the code, not the database file. Re-registering the same name with a
    different configuration raises ValueError; re-registering the identical
    configuration is a no-op.

    Args:
        hikv: Hikv instance
        name: Unique name for this nstore instance (used as prefix)
        n: Number of elements in tuples

    Returns:
        NStore instance with the specified configuration
    """
    prefix = (name,)
    existing = hikv.subspace.get(name)
    if existing is not None and (existing.prefix != prefix or existing.n != n):
        raise ValueError(
            f"nstore {name!r} is already registered with a different configuration"
        )
    nstore_instance = nstore_new(name, prefix, n)
    _nstore_register(hikv, name, nstore_instance)
    return nstore_instance


def _nstore_permute(items: Tuple, index: List[int]) -> Tuple:
    """Permute tuple elements according to index."""
    return tuple(items[i] for i in index)


def _nstore_unpermute(items: Tuple, index: List[int]) -> Tuple:
    """Reverse a permutation to get original tuple."""
    result = [None] * len(items)
    for i, idx in enumerate(index):
        result[idx] = items[i]
    return tuple(result)


def _nstore_register(hikv: Hikv, name: str, nstore: NStore) -> None:
    """Register an NStore instance in the Hikv subspace.

    Args:
        hikv: Hikv instance
        name: Name to register the nstore under
        nstore: NStore instance to register
    """
    hikv.subspace[name] = nstore


def _nstore_get(hikv: Hikv, name: str) -> NStore:
    """Get an NStore instance by name from the Hikv subspace.

    Args:
        hikv: Hikv instance
        name: Name of the nstore to retrieve

    Returns:
        NStore instance

    Raises:
        KeyError: If no nstore with the given name exists
    """
    return hikv.subspace[name]


@transactional
def nstore_delete(txn, name: str, items: Tuple) -> None:
    """Delete a tuple from the nstore."""
    nstore = _nstore_get(txn.cnx.hikv, name)
    assert len(items) == nstore.n, f"Expected {nstore.n} items, got {len(items)}"

    # Delete from all permuted indices
    for subspace, index in enumerate(nstore.indices):
        permuted = _nstore_permute(items, index)
        key = bytes_write(nstore.prefix + (subspace,) + permuted)
        delete(txn, key)


@transactional
def nstore_ask(txn, name: str, items: Tuple) -> bool:
    """Check if a tuple exists in the nstore."""
    nstore = _nstore_get(txn.cnx.hikv, name)
    assert len(items) == nstore.n, f"Expected {nstore.n} items, got {len(items)}"

    # Check base index (subspace 0) with the original tuple
    # The key format is: prefix + (subspace,) + permuted_tuple
    # For subspace 0, the permutation is the identity permutation [0, 1, 2, ...]
    permuted = _nstore_permute(items, nstore.indices[0])
    key = bytes_write(nstore.prefix + (0,) + permuted)
    return query(txn, key) is not None


def _nstore_pattern_to_combination(pattern: Tuple) -> List[int]:
    """Extract positions of non-variable elements from pattern."""
    return [i for i, item in enumerate(pattern) if not isinstance(item, Variable)]


def _nstore_pattern_to_index(
    pattern: Tuple, indices: List[List[int]]
) -> Tuple[List[int], int]:
    """Find the index and subspace that matches the pattern."""
    combination = _nstore_pattern_to_combination(pattern)

    for subspace, index in enumerate(indices):
        # Check if any permutation of combination is a prefix of index
        for perm in itertools.permutations(combination):
            if len(perm) <= len(index) and all(a == b for a, b in zip(perm, index)):
                return (index, subspace)

    raise ValueError(f"No matching index found for pattern {pattern}")


def _nstore_pattern_to_prefix(pattern: Tuple, index: List[int]) -> Tuple:
    """Extract the concrete prefix from pattern for range query."""
    result = []
    for idx in index:
        value = pattern[idx]
        if isinstance(value, Variable):
            break
        result.append(value)
    return tuple(result)


def _nstore_bind_pattern(pattern: Tuple, bindings: Dict[str, Any]) -> Tuple:
    """Replace variables in pattern with their bound values."""
    return tuple(
        bindings[item.name]
        if isinstance(item, Variable) and item.name in bindings
        else item
        for item in pattern
    )


def _encoded_equal(a: Any, b: Any) -> bool:
    """Type-strict value equality: same type and same encoded bytes, matching
    the key encoding where 1, 1.0 and True are distinct and NaN equals itself
    by bit pattern."""
    return bytes_write((a,)) == bytes_write((b,))


def _nstore_bind_tuple(
    pattern: Tuple, tuple_items: Tuple, seed: Dict[str, Any]
) -> Optional[Dict[str, Any]]:
    """Bind variables in pattern to values from matching tuple.

    Returns None when the tuple does not match: a Variable that appears more
    than once in the pattern must bind to the same value (by encoding, i.e.
    type-strict) at every position.
    """
    result = dict(seed)
    for pattern_item, tuple_item in zip(pattern, tuple_items):
        if isinstance(pattern_item, Variable):
            if pattern_item.name in result and not _encoded_equal(
                result[pattern_item.name], tuple_item
            ):
                return None
            result[pattern_item.name] = tuple_item
    return result


@transactional
def nstore_query(
    txn, name: str, pattern: Tuple, *patterns: Tuple
) -> List[Dict[str, Any]]:
    """Query tuples matching pattern and optional additional where patterns."""
    nstore = _nstore_get(txn.cnx.hikv, name)
    all_patterns = [pattern, *patterns]

    # Start with initial empty binding
    bindings = [{}]

    # Process each pattern
    for pat in all_patterns:
        assert len(pat) == nstore.n, (
            f"Pattern length {len(pat)} doesn't match nstore size {nstore.n}"
        )

        new_bindings = []

        for binding in bindings:
            # Bind variables in pattern with current bindings
            bound_pattern = _nstore_bind_pattern(pat, binding)

            # Find matching index
            index, subspace = _nstore_pattern_to_index(bound_pattern, nstore.indices)

            # Build prefix for range query
            prefix_items = _nstore_pattern_to_prefix(bound_pattern, index)
            key_start = bytes_write(nstore.prefix + (subspace,) + prefix_items)
            key_end = bytes_next(key_start)

            # Range scan (unbounded above when no successor exists)
            if key_end is None:
                cursor = txn.cnx.sqlite.execute(
                    f"SELECT key, value FROM {txn.cnx.hikv.name}"
                    " WHERE key >= ? ORDER BY key ASC",
                    (key_start,),
                )
                results = [(row[0], row[1]) for row in cursor]
            else:
                results = query(txn, key_start, key_end)

            for key, _ in results:
                # Decode key
                unpacked = bytes_read(key)

                # Extract tuple (skip prefix + subspace); skip foreign keys
                # that share the byte prefix but are not n-tuples
                permuted_tuple = unpacked[len(nstore.prefix) + 1 :]
                if len(permuted_tuple) != nstore.n:
                    continue

                # Reverse permutation
                original_tuple = _nstore_unpermute(permuted_tuple, index)

                # Bind variables from pattern; None means the tuple does not
                # match (a repeated Variable bound to different values)
                new_binding = _nstore_bind_tuple(pat, original_tuple, binding)
                if new_binding is not None:
                    new_bindings.append(new_binding)

        bindings = new_bindings

    # Multiple patterns can produce the same binding via different paths;
    # return each distinct binding once, preserving order. The marker uses the
    # encoded values so bindings that differ only by type (1 vs 1.0 vs True)
    # stay distinct, matching _encoded_equal.
    seen = _builtin_set()
    out = []
    for binding in bindings:
        marker = tuple(sorted((k, bytes_write((v,))) for k, v in binding.items()))
        if marker not in seen:
            seen.add(marker)
            out.append(binding)
    return out


@transactional
def nstore_count(txn, name: str, pattern: Tuple) -> int:
    """Count tuples matching pattern."""
    nstore = _nstore_get(txn.cnx.hikv, name)
    assert len(pattern) == nstore.n, (
        f"Pattern length {len(pattern)} doesn't match nstore size {nstore.n}"
    )

    # Find matching index
    index, subspace = _nstore_pattern_to_index(pattern, nstore.indices)

    # Build prefix for range query (key_end None means unbounded above)
    prefix_items = _nstore_pattern_to_prefix(pattern, index)
    key_start = bytes_write(nstore.prefix + (subspace,) + prefix_items)
    key_end = bytes_next(key_start)

    return count(txn, key_start, key_end)


@transactional
def nstore_bytes(txn, name: str, pattern: Tuple) -> int:
    """Sum the length of bytes in keys and values for tuples matching pattern."""
    nstore = _nstore_get(txn.cnx.hikv, name)
    assert len(pattern) == nstore.n, (
        f"Pattern length {len(pattern)} doesn't match nstore size {nstore.n}"
    )

    # Find matching index
    index, subspace = _nstore_pattern_to_index(pattern, nstore.indices)

    # Build prefix for range query (key_end None means unbounded above)
    prefix_items = _nstore_pattern_to_prefix(pattern, index)
    key_start = bytes_write(nstore.prefix + (subspace,) + prefix_items)
    key_end = bytes_next(key_start)

    return bytes(txn, key_start, key_end)


def _hikv_new_connection(hikv: Hikv) -> HikvCnx:
    """Open a new SQLite connection in WAL mode."""
    sqlite = sqlite3.connect(hikv.db_path, check_same_thread=False)
    _cur = sqlite.execute("PRAGMA journal_mode=WAL")
    _cur.fetchall()
    _cur.close()
    return HikvCnx(hikv, sqlite)


def _hikv_worker(hikv: Hikv) -> None:
    """
    Worker thread that processes database operations.

    Each task runs in a single transaction: the worker begins a transaction,
    passes a HikvTxn to the function (so nested @transactional calls only use
    savepoints and never commit on their own), then commits on success or rolls
    back on any exception. A result is always delivered to the caller, even
    for BaseException, so apply() never hangs on a dead worker. A None task is
    the shutdown sentinel sent by close().
    """
    cnx = _hikv_new_connection(hikv)
    with _worker_connections_lock:
        _worker_connections[threading.get_ident()] = HikvTxn(cnx, False)

    try:
        while True:
            task = hikv.worker_queue.get()
            if task is None:
                hikv.worker_queue.task_done()
                break
            task_id, func, args, kwargs, result_queue, readonly = task
            with _worker_connections_lock:
                _worker_connections[threading.get_ident()] = HikvTxn(cnx, readonly)
            try:
                if not cnx.sqlite.in_transaction:
                    cnx.sqlite.execute("BEGIN")
                try:
                    result = func(HikvTxn(cnx, readonly), *args, **kwargs)
                    if inspect.iscoroutine(result):
                        raise TypeError(
                            "fn returned a coroutine: functions passed to "
                            "apply()/apply_async() run inside an open "
                            "transaction and must be synchronous"
                        )
                    cnx.sqlite.commit()
                except BaseException as e:
                    try:
                        cnx.sqlite.rollback()
                    except Exception:
                        pass
                    result = e
                result_queue.put((task_id, result))
            except BaseException as e:
                # Last resort: never leave the caller waiting on result_queue
                try:
                    result_queue.put((task_id, e))
                except Exception:
                    pass
                try:
                    cnx.sqlite.close()
                except Exception:
                    pass
                cnx = _hikv_new_connection(hikv)
                with _worker_connections_lock:
                    _worker_connections[threading.get_ident()] = HikvTxn(cnx, readonly)
            finally:
                hikv.worker_queue.task_done()
    finally:
        with _worker_connections_lock:
            _worker_connections.pop(threading.get_ident(), None)
        cnx.sqlite.close()


def _start_worker_threads(hikv: Hikv, num_threads: Optional[int] = None) -> None:
    """
    Start worker threads for processing database operations.
    """
    num_threads = num_threads if num_threads is not None else hikv.pool_size
    if num_threads < 1:
        raise ProgrammingError(
            f"pool_size must be a positive integer, got {num_threads}"
        )

    # Fast path: once enough workers exist, don't touch worker_lock at all,
    # so submits (readonly or not) and close() never block behind an
    # in-flight write just to start threads
    if len(hikv.worker_threads) >= num_threads:
        return

    with hikv.worker_lock:
        # Don't start more threads than needed
        if len(hikv.worker_threads) >= num_threads:
            return

        # Start new worker threads
        for _ in range(num_threads - len(hikv.worker_threads)):
            thread = threading.Thread(
                target=_hikv_worker, args=(hikv,), daemon=True
            )
            thread.start()
            hikv.worker_threads.append(thread)


def apply(
    hikv: Hikv,
    func: Callable[..., T],
    *args: Any,
    readonly: bool = False,
    **kwargs: Any,
) -> T:
    """
    Execute a function atomically within a worker thread.

    The function runs in a single transaction: it is committed once on
    success and rolled back entirely on error. Nested @transactional
    operations only use savepoints and never commit on their own.

    ``func`` runs inside an open transaction on a pool worker thread, so it
    must be synchronous and thread-safe. Do not use async code (await) from
    within a transaction — it is not safe: the transaction would be held open
    across event-loop suspensions. Async callers should ``await
    apply_async(db, sync_fn)`` instead. An ``async def`` func raises
    TypeError.

    Args:
        hikv: The Hikv configuration and state.
        func: The function to execute. It receives a HikvTxn as first parameter.
            Must be a plain (synchronous, thread-safe) function.
        *args: Arguments to pass to the function (after the transaction).
        readonly: If True, skip the worker lock and mark the transaction
            readonly: write operations (set/delete) assert against it in
            debug mode (asserts are compiled out under python -O).
        **kwargs: Keyword arguments to pass to the function.

    Returns:
        The result of the function execution.

    Raises:
        ProgrammingError: If the instance was closed with close(). Calling
            apply() reentrantly from inside a worker (i.e. from within
            another apply() on the same instance) is allowed: the inner
            call runs inline on the worker's connection inside the current
            transaction, using a savepoint, and never commits on its own.

    func must be synchronous and thread-safe (see the docstring note above);
    an ``async def`` func raises TypeError.
    """
    if inspect.iscoroutinefunction(func):
        raise TypeError(
            "apply() does not accept async def functions: fn runs inside an open "
            "transaction on a worker thread and must be synchronous and "
            "thread-safe; await apply_async(db, fn) from async callers instead"
        )
    handled, out = _apply_reentrant(hikv, func, args, kwargs, readonly)
    if handled:
        return cast(T, out)
    task_id, result_queue, lock_held = _apply_submit(hikv, func, args, kwargs, readonly)
    try:
        # Wait for the result
        task_id_result, result = result_queue.get()

        # Check if we got the right result
        if task_id_result != task_id:
            raise RuntimeError("Received result for wrong task")

        # Handle exceptions
        if isinstance(result, BaseException):
            raise result

        return result
    finally:
        # Release lock for write operations
        if lock_held:
            hikv.worker_lock.release()


def _apply_reentrant(
    hikv: Hikv, func: Callable[..., T], args: Tuple, kwargs: Dict, readonly: bool
) -> Tuple[bool, Optional[T]]:
    """Run func inline if called from one of hikv's own worker threads.

    Returns (handled, result). A reentrant call runs on the worker's own
    connection inside the current transaction, using a savepoint, instead of
    enqueueing a task that the busy worker could never run (deadlock). The
    readonly flag is inherited from the outer transaction (effective readonly
    is the OR of both), so a readonly apply can never commit writes through a
    nested non-readonly call.
    """
    with _worker_connections_lock:
        worker_txn = _worker_connections.get(threading.get_ident())
    if worker_txn is None or worker_txn.hikv is not hikv:
        return False, None
    effective_readonly = readonly or worker_txn.readonly
    sqlite = worker_txn.cnx.sqlite  # raw connection: savepoints are hikv-internal
    savepoint = "hikv_sp_%d" % next(_hikv_savepoint_ids)
    sqlite.execute("SAVEPOINT %s" % savepoint)
    try:
        out = func(HikvTxn(worker_txn.cnx, effective_readonly), *args, **kwargs)
    except BaseException:
        sqlite.execute("ROLLBACK TO %s" % savepoint)
        sqlite.execute("RELEASE %s" % savepoint)
        raise
    sqlite.execute("RELEASE %s" % savepoint)
    return True, out


def _apply_submit(
    hikv: Hikv, func: Callable[..., T], args: Tuple, kwargs: Dict, readonly: bool
) -> Tuple[int, "queue.Queue", bool]:
    """Check lifecycle, start workers if needed, serialize writes, enqueue the
    task. Returns (task_id, result_queue, lock_held)."""
    with _lifecycle_lock:
        # A closed instance never accepts new tasks: enqueueing one after the
        # shutdown sentinels would leave the caller waiting forever.
        if id(hikv) in _closed_dbs:
            raise ProgrammingError(
                "this Hikv instance is closed; call new() to open the database again"
            )
        # Start worker threads if not already running. Once enough workers
        # exist this takes the fast path and never touches worker_lock.
        _start_worker_threads(hikv)

    # Serialize writes on worker_lock OUTSIDE the lifecycle lock, so a writer
    # queued behind an in-flight write never blocks close() or readonly submits.
    lock_held = False
    if not readonly:
        hikv.worker_lock.acquire()
        lock_held = True
    try:
        with _lifecycle_lock:
            # Re-check closed: close() may have run while we waited on the lock
            if id(hikv) in _closed_dbs:
                raise ProgrammingError(
                    "this Hikv instance is closed; call new() to open the "
                    "database again"
                )
            # Create a result queue for this specific call
            result_queue = queue.Queue()

            # Generate a unique task ID
            task_id = id(result_queue)

            # Put the task in the worker queue
            hikv.worker_queue.put(
                (task_id, func, args, kwargs, result_queue, readonly)
            )
        return task_id, result_queue, lock_held
    except BaseException:
        if lock_held:
            hikv.worker_lock.release()
        raise


async def apply_async(
    hikv: Hikv,
    func: Callable[..., T],
    *args: Any,
    readonly: bool = False,
    **kwargs: Any,
) -> T:
    """Async variant of apply(): run func atomically on a worker thread without
    blocking the event loop.

    All semantics of apply() hold: single transaction per call,
    savepoint-only nesting, ProgrammingError on a closed instance. func runs
    inside an open transaction on a pool worker thread, so it must be
    synchronous and thread-safe — an ``async def`` func raises TypeError.
    Awaiting inside a transaction is not safe (the transaction would be held
    open across event-loop suspensions); the async-ness belongs to the caller:
    ``await apply_async(db, sync_fn)``.

    Args:
        hikv: The Hikv configuration and state.
        func: The function to execute. It receives a HikvTxn as first
            parameter. Must be a plain (synchronous, thread-safe) function.
        *args: Arguments to pass to the function (after the transaction).
        readonly: If True, skip the worker lock and mark the transaction
            readonly (see apply()).
        **kwargs: Keyword arguments to pass to the function.

    Returns:
        The result of the function execution.
    """
    if inspect.iscoroutinefunction(func):
        raise TypeError(
            "apply_async() does not accept async def functions: fn runs inside "
            "an open transaction on a worker thread and must be synchronous and "
            "thread-safe; awaiting inside a transaction is not safe"
        )
    # If called from one of this instance's worker threads (e.g. a nested
    # event loop inside fn), run inline via a savepoint: enqueueing a task
    # would deadlock the busy worker. This check must happen on the calling
    # thread, before any delegation to the executor. _apply_reentrant also
    # makes the readonly flag inherit the outer transaction's.
    handled, out = _apply_reentrant(hikv, func, args, kwargs, readonly)
    if handled:
        return cast(T, out)
    # Run the whole blocking apply() (locks, enqueue, wait, release) on one
    # executor thread, so the event loop is never blocked. One executor
    # thread per in-flight call keeps the lock ordering acyclic: executor
    # threads only ever wait on workers, and workers never wait on executor
    # threads.
    result = await asyncio.to_thread(apply, hikv, func, *args, readonly=readonly, **kwargs)
    return cast(T, result)


@transactional
def query(
    txn,
    key: _builtin_bytes,
    other: Optional[_builtin_bytes] = None,
    offset: int = 0,
    limit: Optional[int] = None,
) -> Any:
    """Query key-value pairs from the database.

    Args:
        conn: SQLite connection
        key: Key to query
        other: Optional end key for range queries
        offset: Number of results to skip
        limit: Maximum results to return

    Returns:
        If other is None: value associated with key, or None if not found
        If other is not None: list of (key, value) tuples in range [key, other)
    """
    if other is None:
        # Single key lookup
        cursor = txn.cnx.sqlite.execute(
            f"SELECT value FROM {txn.cnx.hikv.name} WHERE key = ?", (key,)
        )
        result = cursor.fetchone()
        cursor.close()
        return result[0] if result else None
    else:
        # Range query inspired by storage_db_query
        if key <= other:
            # Forward scan: key <= k < other
            hiquery = f"SELECT key, value FROM {txn.cnx.hikv.name} WHERE key >= ? AND key < ? ORDER BY key ASC"
            params: List[Any] = [key, other]
        else:
            # Reverse scan: other <= k < key, descending order
            hiquery = f"SELECT key, value FROM {txn.cnx.hikv.name} WHERE key >= ? AND key < ? ORDER BY key DESC"
            params: List[Any] = [other, key]

        if limit is not None:
            hiquery += " LIMIT ?"
            params.append(limit)
            if offset > 0:
                hiquery += " OFFSET ?"
                params.append(offset)
        elif offset > 0:
            hiquery += " LIMIT -1 OFFSET ?"
            params.append(offset)

        cursor = txn.cnx.sqlite.execute(hiquery, params)
        return [(row[0], row[1]) for row in cursor]


@transactional
def set(txn, key: _builtin_bytes, value: _builtin_bytes) -> None:
    """Set a key-value pair in the database.

    Args:
        conn: SQLite connection
        key: Key to set
        value: Value to associate with the key
    """
    assert not txn.readonly, "set() is a write operation, not allowed in a readonly apply"
    assert isinstance(key, _builtin_bytes), f"key must be bytes, got {type(key)}"
    assert isinstance(value, _builtin_bytes), f"value must be bytes, got {type(value)}"
    cursor = txn.cnx.sqlite.cursor()
    cursor.execute(
        f"INSERT OR REPLACE INTO {txn.cnx.hikv.name} (key, value) VALUES (?, ?)",
        (key, value),
    )
    cursor.close()


@transactional
def delete(
    txn,
    key: _builtin_bytes,
    other: Optional[_builtin_bytes] = None,
) -> int:
    """Delete key-value pairs from the database.

    Args:
        conn: SQLite connection
        key: Key to delete (inclusive)
        other: Optional end key (exclusive) for range delete

    Returns:
        Number of rows deleted

    Behavior:
        - If other is None: delete the single key
        - If other is not None: delete [min(key, other), max(key, other))
    """
    assert not txn.readonly, "delete() is a write operation, not allowed in a readonly apply"
    if other is None:
        # Single key delete
        cursor = txn.cnx.sqlite.cursor()
        cursor.execute(f"DELETE FROM {txn.cnx.hikv.name} WHERE key = ?", (key,))
        rowcount = cursor.rowcount
        cursor.close()
        return rowcount
    else:
        # Range delete: [min(key, other), max(key, other))
        lo, hi = (key, other) if key <= other else (other, key)
        cursor = txn.cnx.sqlite.cursor()
        cursor.execute(
            f"DELETE FROM {txn.cnx.hikv.name} WHERE key >= ? AND key < ?", (lo, hi)
        )
        rowcount = cursor.rowcount
        cursor.close()
        return rowcount


@transactional
def bytes(
    txn,
    key: _builtin_bytes,
    other: Optional[_builtin_bytes] = None,
    offset: int = 0,
    limit: Optional[int] = None,
) -> int:
    """Calculate total bytes (key lengths + value lengths) in a key range.

    Args:
        conn: SQLite connection
        key: Start key (inclusive)
        other: End key (exclusive), or None to scan to the end of the keyspace
        offset: Number of results to skip
        limit: Maximum results to consider

    Returns:
        Total bytes (key lengths + value lengths)

    Behavior:
        - Scans [min(key, other), max(key, other)) in both directions
        - If other is None: scans [key, +inf) in ascending order
    """
    if other is None:
        # Unbounded scan: key <= k
        base_query = f"SELECT key, value FROM {txn.cnx.hikv.name} WHERE key >= ? ORDER BY key ASC"
        params: List[Any] = [key]
    elif key <= other:
        # Forward scan: key <= k < other
        base_query = f"SELECT key, value FROM {txn.cnx.hikv.name} WHERE key >= ? AND key < ? ORDER BY key ASC"
        params: List[Any] = [key, other]
    else:
        # Reverse scan: other <= k < key, descending order
        base_query = f"SELECT key, value FROM {txn.cnx.hikv.name} WHERE key >= ? AND key < ? ORDER BY key DESC"
        params: List[Any] = [other, key]

    if limit is not None:
        base_query += " LIMIT ?"
        params.append(limit)
        if offset > 0:
            base_query += " OFFSET ?"
            params.append(offset)
    elif offset > 0:
        base_query += " LIMIT -1 OFFSET ?"
        params.append(offset)

    # Wrap in SUM query
    hiquery = f"SELECT COALESCE(SUM(LENGTH(key) + LENGTH(value)), 0) FROM ({base_query})"
    cursor = txn.cnx.sqlite.execute(hiquery, params)
    row = cursor.fetchone()
    cursor.close()
    return row[0]


@transactional
def count(
    txn,
    key: _builtin_bytes,
    other: Optional[_builtin_bytes] = None,
    offset: int = 0,
    limit: Optional[int] = None,
) -> int:
    """Count the number of key-value pairs in a key range.

    Args:
        conn: SQLite connection
        key: Start key (inclusive)
        other: End key (exclusive), or None to scan to the end of the keyspace
        offset: Number of results to skip
        limit: Maximum results to count

    Returns:
        Number of key-value pairs in the range

    Behavior:
        - Scans [min(key, other), max(key, other)) in both directions
        - If other is None: scans [key, +inf) in ascending order
    """
    if other is None:
        # Unbounded scan: key <= k
        base_query = (
            f"SELECT key FROM {txn.cnx.hikv.name} WHERE key >= ? ORDER BY key ASC"
        )
        params: List[Any] = [key]
    elif key <= other:
        # Forward scan: key <= k < other
        base_query = (
            f"SELECT key FROM {txn.cnx.hikv.name} WHERE key >= ? AND key < ? ORDER BY key ASC"
        )
        params: List[Any] = [key, other]
    else:
        # Reverse scan: other <= k < key
        base_query = (
            f"SELECT key FROM {txn.cnx.hikv.name} WHERE key >= ? AND key < ? ORDER BY key DESC"
        )
        params: List[Any] = [other, key]

    if limit is not None:
        base_query += " LIMIT ?"
        params.append(limit)
        if offset > 0:
            base_query += " OFFSET ?"
            params.append(offset)
    elif offset > 0:
        base_query += " LIMIT -1 OFFSET ?"
        params.append(offset)

    # Wrap in COUNT query
    hiquery = f"SELECT COUNT(*) FROM ({base_query})"
    cursor = txn.cnx.sqlite.execute(hiquery, params)
    row = cursor.fetchone()
    cursor.close()
    return row[0]


def close(hikv: Hikv) -> None:
    """Stop the worker threads of a Hikv instance and release its database file.

    After close(), the file can be opened again with a fresh new() instance.
    close() is terminal and idempotent: apply() on a closed instance raises
    ProgrammingError instead of resurrecting worker threads.

    Workers are joined with a timeout (_CLOSE_JOIN_TIMEOUT). The file is only
    released once every worker has exited; if a task outlived the timeout,
    the path stays reserved (new() on it raises ProgrammingError) so a new
    instance can never share the file with a still-running old worker.
    """
    with _lifecycle_lock:
        if id(hikv) in _closed_dbs:
            return
        _closed_dbs[id(hikv)] = hikv
        real = os.path.realpath(hikv.db_path)
        # Shutdown sentinel, one per worker; queued after any pending tasks.
        # The lifecycle lock guarantees no task can be enqueued after these.
        for _ in hikv.worker_threads:
            hikv.worker_queue.put(None)
    threads = list(hikv.worker_threads)
    for thread in threads:
        thread.join(timeout=_CLOSE_JOIN_TIMEOUT)
    hikv.worker_threads.clear()
    # Release the file only once no worker can still write to it
    if all(not thread.is_alive() for thread in threads):
        with _open_dbs_lock:
            if _open_dbs.get(real) is hikv:
                del _open_dbs[real]


def new(
    db_path: str = DEFAULT_DB_PATH,
    pool_size: Optional[int] = None,
    name: str = "kv_store",
) -> Hikv:
    """
    Create a new Hikv instance with an initialized table.

    Only one Hikv instance may have a given database file open at a time;
    call close() on the previous instance before reopening the file.

    Args:
        db_path: Path to the SQLite database file.
        pool_size: Maximum number of worker threads. Must be >= 1.
        name: Name of the table to create with key and value BLOB fields.
            Must be a valid identifier. All operations use this table.

    Returns:
        A Hikv namedtuple with configuration and state.

    Raises:
        ProgrammingError: If db_path is ":memory:" (not supported), if
            pool_size is less than 1, if name is not a valid non-keyword
            identifier, or if another Hikv instance already has this database
            file open.
    """
    if db_path == ":memory:":
        raise ProgrammingError(
            "in-memory databases are not supported: each pooled connection "
            "would get its own private database; use a file path instead"
        )
    # Calculate default pool size if not provided
    if pool_size is None:
        pool_size = pool_size_default()
    if pool_size < 1:
        raise ProgrammingError(
            f"pool_size must be a positive integer, got {pool_size}"
        )
    if not name.isidentifier() or name.upper() in _SQLITE_KEYWORDS:
        raise ProgrammingError(
            f"table name must be a valid non-keyword identifier, got {name!r}"
        )

    # Register the database file so no second instance can open it
    real = os.path.realpath(db_path)
    with _open_dbs_lock:
        if real in _open_dbs:
            raise ProgrammingError(
                f"another Hikv instance is already open on {db_path!r}; "
                "call close() on it first"
            )

    # Create the Hikv instance
    hikv = Hikv(
        db_path=db_path,
        pool_size=pool_size,
        worker_queue=queue.Queue(),
        worker_threads=[],
        worker_lock=threading.Lock(),
        subspace={},
        name=name,
    )

    try:
        # Check-and-register atomically: two threads racing new() on the same
        # path must not both end up with a live instance
        with _open_dbs_lock:
            if real in _open_dbs:
                raise ProgrammingError(
                    f"another Hikv instance is already open on {db_path!r}; "
                    "call close() on it first"
                )
            _open_dbs[real] = hikv

        # Initialize the table with key and value BLOB fields
        cnx = sqlite3.connect(hikv.db_path, check_same_thread=False)
        _cur = cnx.execute("PRAGMA journal_mode=WAL")
        _cur.fetchall()
        _cur.close()
        cnx.execute(
            f"""
            CREATE TABLE IF NOT EXISTS {name} (
                key BLOB PRIMARY KEY,
                value BLOB NOT NULL
            )
            """
        )
        cnx.commit()
        cnx.close()
    except BaseException:
        with _open_dbs_lock:
            _open_dbs.pop(real, None)
        raise

    return hikv
