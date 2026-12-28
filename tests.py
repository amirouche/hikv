#!/usr/bin/env python3
"""
Simple tests for core hikv.py functions
"""

import contextlib
import inspect
import os
import sys
import tempfile
import uuid

import pytest

# Add the project root to Python path
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from hikv import (
    BBH,
    Hikv,
    HikvCnx,
    HikvException,
    HikvTxn,
    NStore,
    ProgrammingError,
    Variable,
    apply,
    apply_async,
    bytes,
    bytes_next,
    bytes_read,
    bytes_write,
    close,
    count,
    delete,
    # Integration test functions
    new,
    nstore,
    nstore_add,
    nstore_ask,
    nstore_bytes,
    nstore_count,
    nstore_delete,
    nstore_indices,
    nstore_new,
    nstore_query,
    pool_size_default,
    query,
    set,
    transactional,
)


def test_pool_size_default_uses_cpu_count(monkeypatch):
    """Test that pool_size_default uses CPU count"""
    monkeypatch.setattr(os, "cpu_count", lambda: 4)
    result = pool_size_default()
    assert result == 8  # 2 * 4


def test_pool_size_default_fallback(monkeypatch):
    """Test fallback when CPU count is not available"""
    monkeypatch.setattr(os, "cpu_count", lambda: None)
    result = pool_size_default()
    assert result == 4  # POOL_SIZE_DEFAULT


def test_bytes_write_read_roundtrip():
    """Test that bytes_write and bytes_read work together"""
    original = (
        None,
        True,
        False,
        0,
        1,
        -1,
        3.14,
        b"hello",
        "world",
        (1, 2, 3),
        (4, 5, 6),
    )
    encoded = bytes_write(original)
    decoded = bytes_read(encoded)
    assert decoded == original


def test_bytes_write_none():
    """Test encoding None"""
    assert bytes_write((None,)) == b"\x00"


def test_bytes_write_boolean():
    """Test encoding booleans (False sorts before True)"""
    assert bytes_write((False,)) == b"\x08"
    assert bytes_write((True,)) == b"\x09"


def test_bytes_write_integers():
    """Test encoding integers (negatives sort before zero before positives)"""
    assert bytes_write((-42,)) == b"\x04\xff\xff\xff\xff\xff\xff\xff\xd5"
    assert bytes_write((0,)) == b"\x05"
    assert bytes_write((42,)) == b"\x06\x00\x00\x00\x00\x00\x00\x00*"


def test_bytes_write_float():
    """Test encoding floats"""
    encoded = bytes_write((3.14,))
    assert len(encoded) == 9  # 1 byte type + 8 bytes float


def test_bytes_write_string():
    """Test encoding strings"""
    encoded = bytes_write(("hello",))
    assert encoded.startswith(b"\x02hello\x00")


def test_bytes_write_bytes():
    """Test encoding bytes"""
    encoded = bytes_write((b"hello",))
    assert encoded.startswith(b"\x01hello\x00")


def test_bytes_write_uuid():
    """Test encoding UUID"""
    test_uuid = uuid.UUID("12345678-1234-5678-1234-567812345678")
    encoded = bytes_write((test_uuid,))
    assert len(encoded) == 17  # 1 byte type + 16 bytes UUID


def test_bytes_write_bbh():
    """Test encoding BBH"""
    test_bbh = BBH("a" * 64)  # 64 char hex string
    encoded = bytes_write((test_bbh,))
    assert len(encoded) == 33  # 1 byte type + 32 bytes hash


def test_bytes_write_nested():
    """Test encoding nested tuples"""
    original = ((1, 2), (3, 4))
    encoded = bytes_write(original)
    decoded = bytes_read(encoded)
    assert decoded == original


def test_bytes_next_simple():
    """Test bytes_next with simple cases"""
    assert bytes_next(b"\x00") == b"\x01"
    assert bytes_next(b"\x01") == b"\x02"
    assert bytes_next(b"\xff") is None


def test_bytes_next_multi_byte():
    """Test bytes_next with multi-byte sequences"""
    assert bytes_next(b"\x00\x00") == b"\x00\x01"
    # Note: bytes_next returns the next byte sequence, which may be shorter
    # when there's trailing 0xFF bytes
    result = bytes_next(b"\x00\xff")
    assert result == b"\x01"  # This is correct behavior
    assert bytes_next(b"\xff\xff") is None


def test_nstore_indices_n_1():
    """Test nstore_indices for n=1"""
    indices = nstore_indices(1)
    assert len(indices) == 1
    assert indices[0] == [0]


def test_nstore_indices_n_2():
    """Test nstore_indices for n=2"""
    indices = nstore_indices(2)
    assert len(indices) == 2
    assert [0, 1] in indices
    assert [1, 0] in indices


def test_nstore_indices_n_3():
    """Test nstore_indices for n=3"""
    indices = nstore_indices(3)
    assert len(indices) == 3  # C(3,1) = 3
    expected = [[0, 1, 2], [1, 2, 0], [2, 0, 1]]
    for idx in indices:
        assert idx in expected


def test_nstore_indices_n_4():
    """Test nstore_indices for n=4"""
    indices = nstore_indices(4)
    assert len(indices) == 6  # C(4,2) = 6


def test_nstore_new():
    """Test nstore_new function"""
    prefix = ("test",)
    n = 2
    name = "test_store"
    nstore = nstore_new(name, prefix, n)

    assert nstore.prefix == prefix
    assert nstore.n == n
    assert nstore.name == name
    assert len(nstore.indices) == 2  # C(2,1) = 2


def test_bbh_creation_with_bytes():
    """Test BBH creation with bytes: normalized to canonical lowercase hex"""
    hash_bytes = b"\x00" * 32  # 32 bytes
    bbh = BBH(hash_bytes)
    assert bbh.value == "00" * 32  # 32 bytes -> 64 hex chars
    assert bbh == BBH("0" * 64)  # bytes and hex forms are the same value
    # encoding roundtrips to the identical value
    assert bytes_read(bytes_write((bbh,))) == (bbh,)


def test_bbh_creation_with_hex_string():
    """Test BBH creation with hex string"""
    hash_hex = "0" * 64  # 64 hex characters
    bbh = BBH(hash_hex)
    assert bbh.value == hash_hex


def test_variable_creation():
    """Test Variable creation"""
    var = Variable("test_var")
    assert var.name == "test_var"


def test_variable_equality():
    """Test Variable equality"""
    var1 = Variable("test")
    var2 = Variable("test")
    var3 = Variable("other")

    assert var1 == var2
    assert var1 != var3


def test_nstore_creation():
    """Test NStore creation"""
    prefix = ("test",)
    n = 3
    indices = [[0, 1, 2], [1, 2, 0], [2, 0, 1]]
    name = "test_store"

    nstore = NStore(prefix=prefix, n=n, indices=indices, name=name)

    assert nstore.prefix == prefix
    assert nstore.n == n
    assert nstore.indices == indices
    assert nstore.name == name


def test_hikv_creation():
    """Test Hikv namedtuple creation"""
    db = Hikv(
        db_path="test.db",
        pool_size=4,
        worker_queue=None,
        worker_threads=[],
        worker_lock=None,
        subspace={},
    )

    assert db.db_path == "test.db"
    assert db.pool_size == 4


def test_hikv_cnx_creation():
    """Test HikvCnx creation"""
    db = Hikv(
        db_path="test.db",
        pool_size=4,
        worker_queue=None,
        worker_threads=[],
        worker_lock=None,
        subspace={},
    )

    # Create a mock connection
    mock_conn = object()
    cnx = HikvCnx(db, mock_conn)

    assert cnx.hikv == db
    assert cnx.sqlite == mock_conn


def test_hikv_txn_creation():
    """Test HikvTxn creation"""
    # Create a mock connection
    mock_cnx = object()
    txn = HikvTxn(mock_cnx)

    assert txn.cnx == mock_cnx


@contextlib.contextmanager
def temp_hikv_db(pool_size=2):
    """Context manager for creating a temporary Hikv database.

    Yields:
        db: A Hikv instance connected to a temporary database
    """
    with tempfile.NamedTemporaryFile(suffix=".db", delete=False) as tmp_file:
        db_path = tmp_file.name

    try:
        # Create and yield the Hikv instance
        db = new(db_path=db_path, pool_size=pool_size)
        yield db
    finally:
        close(db)
        # Clean up the temporary database files (including WAL sidecars)
        for suffix in ("", "-wal", "-shm"):
            path = db_path + suffix
            if os.path.exists(path):
                os.unlink(path)


def test_hikv_basic_workflow():
    """Test the basic hikv workflow: create, set, get, delete"""

    with temp_hikv_db(pool_size=2) as db:
        # 1. Test basic key-value operations using apply
        # Set a key-value pair
        def set_test_data(cnx):
            set(cnx, b"test_key", b"test_value")

        apply(db, set_test_data)

        # Get the value back
        def get_test_data(cnx):
            return query(cnx, b"test_key")

        result = apply(db, get_test_data)
        assert result == b"test_value", f"Expected b'test_value', got {result}"

        # Test count
        def count_all(cnx):
            return count(cnx, b"", b"\xff")

        count_result = apply(db, count_all)
        assert count_result == 1, f"Expected 1 item, got {count_result}"

        # Test bytes calculation
        def calc_bytes(cnx):
            return bytes(cnx, b"", b"\xff")

        bytes_result = apply(db, calc_bytes)
        expected_bytes = len(b"test_key") + len(b"test_value")
        assert bytes_result == expected_bytes, (
            f"Expected {expected_bytes}, got {bytes_result}"
        )

        # 2. Test deletion
        def delete_test_data(cnx):
            return delete(cnx, b"test_key")

        delete_count = apply(db, delete_test_data)
        assert delete_count == 1, f"Expected 1 deletion, got {delete_count}"

        # Verify deletion
        result_after_delete = apply(db, get_test_data)
        assert result_after_delete is None, (
            f"Expected None after deletion, got {result_after_delete}"
        )


def test_nstore_workflow():
    """Test nstore functionality: create store, add tuples, query, delete"""

    with temp_hikv_db(pool_size=2) as db:
        # 1. Create an nstore for 3-tuples (automatically registered)
        nstore(db, "test_relations", 3)

        # 2. Add some test data
        def add_test_tuples(cnx):
            # Add some test tuples: (subject, predicate, object)
            tuples_to_add = [
                ("alice", "knows", "bob"),
                ("bob", "knows", "charlie"),
                ("alice", "likes", "python"),
                ("bob", "likes", "rust"),
            ]

            for tuple_data in tuples_to_add:
                nstore_add(cnx, "test_relations", tuple_data)

        apply(db, add_test_tuples)

        # 3. Test nstore_ask (existence check)
        def check_tuple_exists(cnx):
            return nstore_ask(cnx, "test_relations", ("alice", "knows", "bob"))

        exists = apply(db, check_tuple_exists)
        assert exists is True, "Expected tuple to exist"

        # 4. Test nstore_count
        def count_relations(cnx):
            return nstore_count(
                cnx, "test_relations", (Variable("s"), Variable("p"), Variable("o"))
            )

        total_count = apply(db, count_relations)
        assert total_count == 4, f"Expected 4 tuples, got {total_count}"

        # 5. Test nstore_query with patterns
        def query_alice_relations(cnx):
            # Query all relations where subject is "alice"
            return nstore_query(
                cnx, "test_relations", ("alice", Variable("p"), Variable("o"))
            )

        alice_results = apply(db, query_alice_relations)
        assert len(alice_results) == 2, (
            f"Expected 2 results for alice, got {len(alice_results)}"
        )

        # Verify the results contain the expected bindings
        found_knows = False
        found_likes = False
        for result in alice_results:
            if result.get("p") == "knows" and result.get("o") == "bob":
                found_knows = True
            elif result.get("p") == "likes" and result.get("o") == "python":
                found_likes = True

        assert found_knows and found_likes, (
            "Expected to find both 'knows' and 'likes' relations for alice"
        )

        # 6. Test nstore_delete
        def delete_bob_relations(cnx):
            # Delete all relations where subject is "bob"
            bob_relations = nstore_query(
                cnx, "test_relations", ("bob", Variable("p"), Variable("o"))
            )
            for relation in bob_relations:
                nstore_delete(
                    cnx, "test_relations", ("bob", relation["p"], relation["o"])
                )

        apply(db, delete_bob_relations)

        # Verify deletion
        remaining_count = apply(db, count_relations)
        assert remaining_count == 2, (
            f"Expected 2 tuples after deletion, got {remaining_count}"
        )


def test_bbh_functionality():
    """Test BBH (Beyond Babel Hash) functionality"""

    with temp_hikv_db(pool_size=2) as db:
        # 1. Test BBH creation and storage
        test_hash_hex = "a" * 64  # 64 char hex string
        test_bbh = BBH(test_hash_hex)

        def store_bbh(cnx):
            # Store BBH as key and value
            set(cnx, bytes_write((test_bbh,)), bytes_write(("metadata",)))

        apply(db, store_bbh)

        # 2. Test retrieval and verification
        def retrieve_bbh(cnx):
            encoded_key = bytes_write((test_bbh,))
            return query(cnx, encoded_key)

        result = apply(db, retrieve_bbh)
        assert result is not None, "Expected to find BBH in storage"

        # Decode the result to verify it's our metadata
        decoded = bytes_read(result)
        assert decoded == ("metadata",), f"Expected ('metadata',), got {decoded}"


def test_transaction_isolation():
    """Test that transactions are properly isolated"""

    with temp_hikv_db(pool_size=2) as db:
        # 1. Set initial data
        def set_initial_data(cnx):
            set(cnx, b"counter", b"0")

        apply(db, set_initial_data)

        # 2. Test multiple concurrent operations
        def increment_counter(cnx):
            current = query(cnx, b"counter")
            if current is None:
                current_value = 0
            else:
                current_value = int(current.decode())

            new_value = current_value + 1
            set(cnx, b"counter", str(new_value).encode())
            return new_value

        # Apply multiple increments
        results = []
        for _ in range(5):
            result = apply(db, increment_counter)
            results.append(result)

        # Verify final counter value
        def get_final_counter(cnx):
            final = query(cnx, b"counter")
            return int(final.decode()) if final else 0

        final_counter = apply(db, get_final_counter)
        assert final_counter == 5, (
            f"Expected final counter to be 5, got {final_counter}"
        )


def test_nstore_bytes():
    """Test nstore_bytes functionality for calculating storage usage"""

    with temp_hikv_db(pool_size=2) as db:
        # 1. Create an nstore and add some data
        nstore(db, "test_bytes", 2)

        def add_test_data(cnx):
            # Add some test tuples
            tuples_to_add = [
                ("user1", "data1"),
                ("user2", "data2"),
                ("user1", "data3"),
            ]

            for tuple_data in tuples_to_add:
                nstore_add(cnx, "test_bytes", tuple_data)

        apply(db, add_test_data)

        # 2. Test nstore_bytes with different patterns
        def calc_bytes_for_user(cnx, user):
            return nstore_bytes(cnx, "test_bytes", (user, Variable("data")))

        # Calculate bytes for user1
        user1_bytes = apply(db, calc_bytes_for_user, "user1")
        assert user1_bytes > 0, "Expected positive byte count for user1"

        # Calculate bytes for user2
        user2_bytes = apply(db, calc_bytes_for_user, "user2")
        assert user2_bytes > 0, "Expected positive byte count for user2"

        # Calculate bytes for all users
        def calc_all_bytes(cnx):
            return nstore_bytes(cnx, "test_bytes", (Variable("user"), Variable("data")))

        total_bytes = apply(db, calc_all_bytes)
        assert total_bytes > 0, "Expected positive total byte count"

        # Verify that total bytes is at least as much as individual user bytes
        assert total_bytes >= user1_bytes + user2_bytes, (
            "Total bytes should be at least sum of individual user bytes"
        )


def test_transactional_decorator():
    """Test the transactional decorator behavior"""

    with temp_hikv_db(pool_size=2) as db:
        # 1. Test that transactional decorator works with HikvCnx
        @transactional
        def test_transactional_function(txn):
            # This function should work when called with a HikvCnx
            set(txn, b"test_key", b"test_value")
            result = query(txn, b"test_key")
            return result

        def run_transactional_test(cnx):
            # Test the transactional function
            result = test_transactional_function(cnx)
            assert result == b"test_value", f"Expected b'test_value', got {result}"

            # Verify the data was actually stored
            stored_result = query(cnx, b"test_key")
            assert stored_result == b"test_value", (
                "Data should be stored after transactional function"
            )

        apply(db, run_transactional_test)

        # 2. Test that transactional decorator handles exceptions properly
        @transactional
        def failing_transactional_function(txn):
            set(txn, b"temp_key", b"temp_value")
            raise ValueError("Test exception")

        def test_exception_handling(cnx):
            # This should raise an exception and rollback
            try:
                failing_transactional_function(cnx)
                raise AssertionError("Expected exception to be raised")
            except ValueError:
                pass  # Expected

            # Verify that the temp data was not stored (rolled back)
            temp_result = query(cnx, b"temp_key")
            assert temp_result is None, (
                "Temp data should not exist after failed transaction"
            )

        apply(db, test_exception_handling)


def test_bytes_write_ordering_within_types():
    """Encoded byte order must match value order within each type"""
    ints = [-(2**63), -5, -1, 0, 1, 5, 2**63]
    encoded = [bytes_write((v,)) for v in ints]
    assert encoded == sorted(encoded)

    floats = [-1e300, -3.14, -0.5, 0.5, 3.14, 1e300]
    encoded_floats = [bytes_write((v,)) for v in floats]
    assert encoded_floats == sorted(encoded_floats)

    bools = [bytes_write((False,)), bytes_write((True,))]
    assert bools == sorted(bools)

    # bools are a separate type from ints: True == 1 but keys differ and
    # bools sort after all numbers
    assert bytes_write((True,)) != bytes_write((1,))
    assert bytes_write((True,)) > bytes_write((2**63,))


def test_bytes_write_zero_float_keeps_type():
    """0.0 and -0.0 must roundtrip as floats, not collapse to int 0"""
    assert bytes_read(bytes_write((0.0,))) == (0.0,)
    assert isinstance(bytes_read(bytes_write((0.0,)))[0], float)
    assert bytes_read(bytes_write((-0.0,)))[0] == 0.0
    assert isinstance(bytes_read(bytes_write((-0.0,)))[0], float)


def test_bytes_write_int_out_of_range():
    """Ints beyond 64-bit payload range raise ValueError, not struct.error"""
    with pytest.raises(ValueError):
        bytes_write((2**64,))
    with pytest.raises(ValueError):
        bytes_write((-(2**64),))


def test_bytes_next_empty_is_none():
    """The empty prefix has no successor byte string"""
    assert bytes_next(b"") is None


def test_range_query_includes_negative_keys():
    """A numeric range scan must include negative keys"""
    with temp_hikv_db(pool_size=2) as db:
        def seed(cnx):
            set(cnx, bytes_write((-5,)), b"neg")
            set(cnx, bytes_write((5,)), b"pos")

        apply(db, seed)
        res = apply(
            db, lambda cnx: query(cnx, bytes_write((-100,)), bytes_write((100,)))
        )
        vals = sorted(bytes_read(k)[0] for k, _ in res)
        assert vals == [-5, 5]


def test_apply_is_atomic_on_exception():
    """A failing apply() rolls back all of its writes (no inner commits)"""
    with temp_hikv_db(pool_size=2) as db:

        def fn(cnx):
            set(cnx, b"a", b"1")
            set(cnx, b"b", b"2")
            raise ValueError("boom")

        with pytest.raises(ValueError):
            apply(db, fn)
        assert apply(db, lambda cnx: query(cnx, b"a")) is None
        assert apply(db, lambda cnx: query(cnx, b"b")) is None


def test_apply_commits_inner_ops_once():
    """Successful apply() persists everything, inner ops do not commit early"""
    with temp_hikv_db(pool_size=2) as db:

        def fn(cnx):
            set(cnx, b"a", b"1")
            nstore_add  # noqa: B018 - keep reference; fn only uses set/query
            return query(cnx, b"a")

        assert apply(db, fn) == b"1"
        assert apply(db, lambda cnx: query(cnx, b"a")) == b"1"


def test_pool_size_zero_forbidden():
    """pool_size < 1 is rejected with hikv.ProgrammingError instead of hanging"""
    assert issubclass(ProgrammingError, HikvException)
    with tempfile.NamedTemporaryFile(suffix=".db", delete=False) as tmp:
        db_path = tmp.name
    try:
        with pytest.raises(ProgrammingError):
            new(db_path=db_path, pool_size=0)
        with pytest.raises(ProgrammingError):
            new(db_path=db_path, pool_size=-3)
    finally:
        for suffix in ("", "-wal", "-shm"):
            path = db_path + suffix
            if os.path.exists(path):
                os.unlink(path)


def test_worker_base_exception_does_not_hang():
    """A BaseException in a worker is delivered to the caller; pool survives"""
    with temp_hikv_db(pool_size=1) as db:

        def boom(cnx):
            raise KeyboardInterrupt

        with pytest.raises(KeyboardInterrupt):
            apply(db, boom)
        # the worker is still alive and the pool still works
        assert apply(db, lambda cnx: query(cnx, b"k")) is None


def test_new_custom_table_name():
    """The name= parameter selects the table used by all operations"""
    with tempfile.NamedTemporaryFile(suffix=".db", delete=False) as tmp:
        db_path = tmp.name
    try:
        db = new(db_path=db_path, pool_size=1, name="custom")
        apply(db, lambda cnx: set(cnx, b"k", b"v"))
        assert apply(db, lambda cnx: query(cnx, b"k")) == b"v"
        with pytest.raises(ProgrammingError):
            new(db_path=db_path, pool_size=1, name='bad"; DROP TABLE x')
        with pytest.raises(ProgrammingError):
            new(db_path=db_path, pool_size=1, name="select")  # SQL keyword
        close(db)
    finally:
        for suffix in ("", "-wal", "-shm"):
            path = db_path + suffix
            if os.path.exists(path):
                os.unlink(path)


def test_nstore_registry_is_in_memory():
    """Schema travels with code: reopening the file does not restore nstores"""
    with tempfile.NamedTemporaryFile(suffix=".db", delete=False) as tmp:
        db_path = tmp.name
    try:
        db = new(db_path=db_path, pool_size=1)
        nstore(db, "rel", 3)
        apply(db, lambda cnx: nstore_add(cnx, "rel", ("a", "b", "c")))
        close(db)
        db2 = new(db_path=db_path, pool_size=1)
        assert "rel" not in db2.subspace
        with pytest.raises(KeyError):
            apply(
                db2,
                lambda cnx: nstore_ask(cnx, "rel", ("a", "b", "c")),
            )
        close(db2)
    finally:
        for suffix in ("", "-wal", "-shm"):
            path = db_path + suffix
            if os.path.exists(path):
                os.unlink(path)


def test_second_instance_same_file_forbidden():
    """Only one Hikv instance may have a database file open at a time"""
    with tempfile.NamedTemporaryFile(suffix=".db", delete=False) as tmp:
        db_path = tmp.name
    try:
        db = new(db_path=db_path, pool_size=1)
        with pytest.raises(ProgrammingError):
            new(db_path=db_path, pool_size=1)
        # after close(), the file can be opened again
        close(db)
        db2 = new(db_path=db_path, pool_size=1)
        apply(db2, lambda cnx: set(cnx, b"k", b"v"))
        assert apply(db2, lambda cnx: query(cnx, b"k")) == b"v"
        close(db2)
    finally:
        for suffix in ("", "-wal", "-shm"):
            path = db_path + suffix
            if os.path.exists(path):
                os.unlink(path)


def test_readonly_allows_reads():
    """readonly=True applies can read"""
    with temp_hikv_db(pool_size=2) as db:
        apply(db, lambda cnx: set(cnx, b"k", b"v"))
        assert apply(db, lambda cnx: query(cnx, b"k"), readonly=True) == b"v"
        assert apply(db, lambda cnx: count(cnx, b"", b"\xff"), readonly=True) == 1


def test_readonly_forbids_writes_in_debug():
    """In debug mode (no -O, asserts active) write ops in a readonly apply
    raise AssertionError and write nothing"""
    with temp_hikv_db(pool_size=2) as db:
        with pytest.raises(AssertionError):
            apply(db, lambda cnx: set(cnx, b"k", b"v"), readonly=True)
        with pytest.raises(AssertionError):
            apply(db, lambda cnx: delete(cnx, b"k"), readonly=True)
        # nothing was written (rolled back)
        assert apply(db, lambda cnx: query(cnx, b"k")) is None


def test_nstore_name_conflict_rejected():
    """Re-registering a name with a different config raises instead of
    silently orphaning the old store's data"""
    with temp_hikv_db(pool_size=1) as db:
        nstore(db, "rel", 2)
        with pytest.raises(ValueError):
            nstore(db, "rel", 3)
        # identical re-registration is a no-op
        nstore(db, "rel", 2)
        assert db.subspace["rel"].n == 2


def test_nstore_query_skips_foreign_keys():
    """Raw keys sharing an nstore's byte prefix must not crash nstore_query"""
    with temp_hikv_db(pool_size=1) as db:
        nstore(db, "rel", 3)
        apply(db, lambda cnx: nstore_add(cnx, "rel", ("a", "b", "c")))
        apply(db, lambda cnx: set(cnx, bytes_write(("rel", 0, "x")), b"evil"))
        apply(db, lambda cnx: set(cnx, bytes_write(("rel", 0, "x", "y", "z", "w")), b"evil2"))
        res = apply(
            db,
            lambda cnx: nstore_query(
                cnx, "rel", (Variable("s"), Variable("p"), Variable("o"))
            ),
        )
        assert res == [{"s": "a", "p": "b", "o": "c"}]


def test_nstore_query_dedupes_bindings():
    """Repeated/overlapping patterns emit each distinct binding once"""
    with temp_hikv_db(pool_size=1) as db:
        nstore(db, "rel", 3)

        def seed(cnx):
            nstore_add(cnx, "rel", ("alice", "knows", "bob"))
            nstore_add(cnx, "rel", ("bob", "knows", "charlie"))

        apply(db, seed)
        res = apply(
            db,
            lambda cnx: nstore_query(
                cnx,
                "rel",
                (Variable("s"), Variable("p"), Variable("o")),
                (Variable("s"), Variable("p"), Variable("o")),
            ),
        )
        assert len(res) == 2


def test_nstore_query_join_via_shared_variable():
    """Patterns sharing a variable are joined, not cross-multiplied"""
    with temp_hikv_db(pool_size=1) as db:
        nstore(db, "rel", 3)

        def seed(cnx):
            nstore_add(cnx, "rel", ("alice", "knows", "bob"))
            nstore_add(cnx, "rel", ("alice", "likes", "python"))
            nstore_add(cnx, "rel", ("bob", "knows", "charlie"))

        apply(db, seed)
        res = apply(
            db,
            lambda cnx: nstore_query(
                cnx,
                "rel",
                (Variable("s"), "knows", Variable("o")),
                (Variable("s"), "likes", Variable("x")),
            ),
        )
        # only alice both knows someone and likes something: the shared
        # variable s must join the two patterns, not cross-multiply them
        assert res == [{"s": "alice", "o": "bob", "x": "python"}]


def test_nstore_query_repeated_variable_enforces_equality():
    """A Variable used twice in one pattern must bind to the same value"""
    with temp_hikv_db(pool_size=1) as db:
        nstore(db, "rel", 3)

        def seed(cnx):
            nstore_add(cnx, "rel", ("a", "a", "a"))
            nstore_add(cnx, "rel", ("a", "b", "a"))

        apply(db, seed)
        res = apply(
            db,
            lambda cnx: nstore_query(cnx, "rel", (Variable("x"), Variable("x"), "a")),
        )
        # ("a", "b", "a") must not match: x would bind to both "a" and "b"
        assert res == [{"x": "a"}]


def test_nstore_indices_cached():
    """Permutation indices are computed once per n and cached at runtime"""
    from hikv import _nstore_indices_cached

    assert _nstore_indices_cached(3) is _nstore_indices_cached(3)
    a = nstore_indices(3)
    b = nstore_indices(3)
    assert a == b
    assert a is not b  # public API hands out fresh lists


def test_bbh_hex_normalized_lowercase():
    """BBH hex strings normalize to lowercase so roundtrips are stable"""
    assert BBH("A" * 64).value == "a" * 64
    assert bytes_read(bytes_write((BBH("A" * 64),))) == (BBH("a" * 64),)


def test_delete_has_no_limit_offset():
    """delete() supports single-key and range deletes only.

    limit/offset were dropped because DELETE ... LIMIT requires SQLite to be
    built with SQLITE_ENABLE_UPDATE_DELETE_LIMIT, which many builds lack.
    """
    params = inspect.signature(delete).parameters
    assert list(params) == ["txn", "key", "other"]

    with temp_hikv_db(pool_size=2) as db:
        apply(db, lambda cnx: [set(cnx, bytes_write((i,)), b"v") for i in range(10)])
        # range delete removes the whole [lo, hi) range and returns the count
        n = apply(db, lambda cnx: delete(cnx, bytes_write((2,)), bytes_write((5,))))
        assert n == 3
        remaining = apply(db, lambda cnx: count(cnx, bytes_write((0,)), bytes_write((10,))))
        assert remaining == 7
        # single-key delete
        n = apply(db, lambda cnx: delete(cnx, bytes_write((0,))))
        assert n == 1
        # reverse argument order deletes the same set
        apply(db, lambda cnx: set(cnx, bytes_write((7,)), b"v"))
        n = apply(db, lambda cnx: delete(cnx, bytes_write((8,)), bytes_write((6,))))
        assert n == 2
        remaining = apply(db, lambda cnx: count(cnx, bytes_write((0,)), bytes_write((10,))))
        assert remaining == 4


def test_memory_db_rejected():
    """:memory: is rejected: each pooled connection would get its own
    private in-memory database, so the table would not exist in workers"""
    with pytest.raises(ProgrammingError):
        new(":memory:")


def test_apply_after_close_raises():
    """close() is terminal: apply() on a closed instance raises
    ProgrammingError; a fresh new() on the same path still works"""
    with tempfile.NamedTemporaryFile(suffix=".db", delete=False) as tmp:
        db_path = tmp.name
    try:
        db = new(db_path=db_path, pool_size=1)
        apply(db, lambda cnx: set(cnx, b"k", b"v"))
        close(db)
        with pytest.raises(ProgrammingError):
            apply(db, lambda cnx: query(cnx, b"k"))
        with pytest.raises(ProgrammingError):
            apply(db, lambda cnx: query(cnx, b"k"), readonly=True)
        close(db)  # idempotent
        db2 = new(db_path=db_path, pool_size=1)
        assert apply(db2, lambda cnx: query(cnx, b"k")) == b"v"
        close(db2)
    finally:
        for suffix in ("", "-wal", "-shm"):
            path = db_path + suffix
            if os.path.exists(path):
                os.unlink(path)


def test_close_during_concurrent_applies_does_not_hang():
    """A task is never enqueued behind a shutdown sentinel: applies racing
    close() either complete or raise ProgrammingError, never hang"""
    import threading

    for _ in range(10):
        with temp_hikv_db(pool_size=2) as db:
            apply(db, lambda cnx: set(cnx, b"k", b"v"))
            errors = []

            def spam(errors=errors):
                while True:
                    try:
                        apply(db, lambda cnx: query(cnx, b"k"), readonly=True)
                    except ProgrammingError:
                        return  # instance closed: expected
                    except Exception as e:  # noqa: BLE001
                        errors.append(e)
                        return

            t = threading.Thread(target=spam)
            t.start()
            close(db)  # temp_hikv_db's finally close() is a no-op (idempotent)
            t.join(timeout=5)
            assert not t.is_alive(), "apply() hung while close() was in progress"
            assert not errors, errors


def test_reentrant_apply_runs_inline():
    """apply() called from inside apply() on the same instance runs inline in
    the current transaction (savepoint) instead of deadlocking, even with
    pool_size=1"""
    with temp_hikv_db(pool_size=1) as db:

        def inner(cnx):
            set(cnx, b"inner", b"1")
            return query(cnx, b"inner")

        def outer(cnx):
            set(cnx, b"outer", b"1")
            r = apply(db, inner)  # reentrant write apply from the worker
            r2 = apply(db, lambda c: query(c, b"inner"), readonly=True)
            return (r, r2)

        assert apply(db, outer) == (b"1", b"1")
        # committed once, by the outer transaction
        assert apply(db, lambda cnx: query(cnx, b"inner")) == b"1"
        assert apply(db, lambda cnx: query(cnx, b"outer")) == b"1"

        # an inner failure rolls back only its own savepoint
        def failing_inner(cnx):
            set(cnx, b"partial", b"x")
            raise ValueError("boom")

        def outer2(cnx):
            set(cnx, b"keep", b"1")
            with pytest.raises(ValueError):
                apply(db, failing_inner)
            return query(cnx, b"keep")

        assert apply(db, outer2) == b"1"
        assert apply(db, lambda cnx: query(cnx, b"keep")) == b"1"
        assert apply(db, lambda cnx: query(cnx, b"partial")) is None


def test_raw_hikvcnx_mid_transaction_forbidden():
    """Passing cnx.cnx (raw HikvCnx) to a @transactional function while a
    transaction is active raises ProgrammingError: it would skip the savepoint
    and let an inner failure leave partial writes"""
    with temp_hikv_db(pool_size=1) as db:

        @transactional
        def fn(cnx):
            set(cnx, b"k", b"v")

        with pytest.raises(ProgrammingError):
            apply(db, lambda cnx: fn(cnx.cnx))
        assert apply(db, lambda cnx: query(cnx, b"k")) is None


def test_transactional_on_bare_hikvcnx_still_works():
    """Outside any transaction, a raw HikvCnx still starts its own
    transaction (the standalone use is supported)"""
    import sqlite3

    with temp_hikv_db(pool_size=1) as db:
        raw = sqlite3.connect(db.db_path, check_same_thread=False)
        try:

            @transactional
            def fn(cnx):
                set(cnx, b"bare", b"1")

            fn(HikvCnx(db, raw))
        finally:
            raw.close()
        assert apply(db, lambda cnx: query(cnx, b"bare")) == b"1"


def test_nstore_indices_large_n_warns():
    """n > 8 permutation-index generation is exponential: warn the user"""
    with pytest.warns(RuntimeWarning, match="n=9"):
        nstore_indices(9)


def test_set_requires_bytes_keys_and_values():
    """set() asserts bytes-only keys and values in debug mode (compiled out
    under python -O): str keys would be stored as TEXT and silently sort
    after all BLOBs, breaking the byte-order contract"""
    with temp_hikv_db(pool_size=1) as db:
        with pytest.raises(AssertionError):
            apply(db, lambda cnx: set(cnx, "strkey", b"v"))
        with pytest.raises(AssertionError):
            apply(db, lambda cnx: set(cnx, b"k", "strval"))
        with pytest.raises(AssertionError):
            apply(db, lambda cnx: set(cnx, b"k", None))
        assert apply(db, lambda cnx: query(cnx, b"k")) is None
        assert apply(db, lambda cnx: query(cnx, "strkey")) is None


def test_variable_cannot_be_encoded():
    """Variable is a namedtuple (tuple subclass); encoding it must fail
    instead of silently storing it as a nested tuple"""
    with pytest.raises(ValueError):
        bytes_write((Variable("x"),))


def test_bytes_write_requires_tuple_or_list():
    """bytes_write asserts a tuple-or-list argument in debug mode (compiled
    out under python -O): a raw bytes/str would otherwise be iterated as ints
    or chars"""
    # the ignore is scoped to these two lines: they deliberately violate the
    # signature to check the runtime assert
    with pytest.raises(AssertionError):
        bytes_write(b"ab")  # ty: ignore[invalid-argument-type]
    with pytest.raises(AssertionError):
        bytes_write("ab")  # ty: ignore[invalid-argument-type]
    # a list encodes exactly like the equivalent tuple
    assert bytes_write([1, 2]) == bytes_write((1, 2))


def test_apply_async_basic():
    """apply_async runs sync functions on a worker without blocking the loop"""
    import asyncio

    with temp_hikv_db(pool_size=2) as db:

        async def main():
            await apply_async(db, lambda cnx: set(cnx, b"k", b"v"))
            return await apply_async(db, lambda cnx: query(cnx, b"k"), readonly=True)

        assert asyncio.run(main()) == b"v"


def test_apply_rejects_async_def():
    """fn passed to apply() runs inside an open transaction on a worker thread
    and must be synchronous and thread-safe: async def raises TypeError"""
    from typing import Any

    with temp_hikv_db(pool_size=1) as db:

        async def afn(cnx) -> None:
            pass  # pragma: no cover - never called

        afn_any: Any = afn  # hide the coroutine type: the TypeError is the point
        with pytest.raises(TypeError, match="apply_async"):
            apply(db, afn_any)


def test_apply_async_rejects_async_def():
    """Async callers use `await apply_async(db, sync_fn)`; the fn itself must
    be sync — awaiting inside a transaction is not safe"""
    import asyncio
    from typing import Any

    with temp_hikv_db(pool_size=1) as db:

        async def afn(cnx) -> None:
            pass  # pragma: no cover - never called

        afn_any: Any = afn
        with pytest.raises(TypeError, match="transaction"):
            asyncio.run(apply_async(db, afn_any))


def test_transactional_rejects_async_def():
    """@transactional is sync-only: awaiting inside a transaction would let a
    savepoint span event-loop suspensions, so async user code must go through
    apply_async instead (covered by the apply_async tests)"""

    async def afn(cnx):
        pass  # pragma: no cover - never called

    with pytest.raises(TypeError, match="apply_async"):
        transactional(afn)


def test_apply_async_concurrent_writes_and_reads():
    """Concurrent apply_async calls: writes serialize, reads interleave, all
    results are delivered"""
    import asyncio

    with temp_hikv_db(pool_size=4) as db:

        async def main():
            async def write(i):
                await apply_async(db, lambda cnx: set(cnx, bytes_write((i,)), b"v"))
                return await apply_async(
                    db, lambda cnx: query(cnx, bytes_write((i,))), readonly=True
                )

            return await asyncio.gather(*[write(i) for i in range(20)])

        results = asyncio.run(main())
        assert results == [b"v"] * 20
        assert (
            apply(db, lambda cnx: count(cnx, bytes_write((0,)), bytes_write((100,))))
            == 20
        )


def test_apply_async_does_not_block_event_loop():
    """While an apply_async write is in flight on a worker, the event loop
    keeps running other tasks"""
    import asyncio

    with temp_hikv_db(pool_size=1) as db:

        async def main():
            ticks = 0

            async def ticker():
                nonlocal ticks
                while True:
                    ticks += 1
                    await asyncio.sleep(0.001)

            def slow(cnx):
                import time

                set(cnx, b"slow", b"1")
                time.sleep(0.05)  # sleeps the worker thread, not the event loop
                return b"done"

            t = asyncio.create_task(ticker())
            r = await apply_async(db, slow)
            t.cancel()
            return r, ticks

        r, ticks = asyncio.run(main())
        assert r == b"done"
        assert ticks > 5, f"event loop was blocked: only {ticks} ticks"


def test_apply_async_after_close_raises():
    import asyncio

    with tempfile.NamedTemporaryFile(suffix=".db", delete=False) as tmp:
        db_path = tmp.name
    try:
        db = new(db_path=db_path, pool_size=1)
        close(db)
        with pytest.raises(ProgrammingError):
            asyncio.run(apply_async(db, lambda cnx: query(cnx, b"k")))
    finally:
        for suffix in ("", "-wal", "-shm"):
            path = db_path + suffix
            if os.path.exists(path):
                os.unlink(path)


def test_apply_async_readonly_forbids_writes():
    import asyncio

    with temp_hikv_db(pool_size=1) as db:

        async def main():
            with pytest.raises(AssertionError):
                await apply_async(db, lambda cnx: set(cnx, b"k", b"v"), readonly=True)
            return await apply_async(db, lambda cnx: query(cnx, b"k"), readonly=True)

        assert asyncio.run(main()) is None


def test_reentrant_apply_async_from_worker():
    """An async caller that happens to run on a worker thread still works:
    apply_async delegates to apply(), whose reentrant path runs inline via a
    savepoint (no deadlock, even with pool_size=1)"""
    import asyncio

    with temp_hikv_db(pool_size=1) as db:

        def inner(cnx):
            set(cnx, b"inner", b"1")
            return query(cnx, b"inner")

        def outer(cnx):
            set(cnx, b"outer", b"1")
            # sync fn on the worker: run a nested loop that awaits apply_async
            return asyncio.run(apply_async(db, inner))

        assert apply(db, outer) == b"1"
        assert apply(db, lambda cnx: query(cnx, b"inner")) == b"1"
        assert apply(db, lambda cnx: query(cnx, b"outer")) == b"1"


def test_new_same_path_concurrent_race_single_winner(monkeypatch):
    """The _open_dbs check-and-register in new() is atomic: two threads racing
    new() on the same path get exactly one live instance; the loser raises
    ProgrammingError"""
    import queue
    import threading
    import time

    class SlowQueue(queue.Queue):
        def __init__(self, *a, **k):
            # widen the window between the first check and the registration
            time.sleep(0.5)
            super().__init__(*a, **k)

    with tempfile.NamedTemporaryFile(suffix=".db", delete=False) as tmp:
        db_path = tmp.name
    monkeypatch.setattr(queue, "Queue", SlowQueue)
    outcomes = {}

    def opener(tag):
        try:
            outcomes[tag] = new(db_path=db_path, pool_size=1)
        except ProgrammingError as e:
            outcomes[tag] = e

    t1 = threading.Thread(target=opener, args=("A",))
    t1.start()
    time.sleep(0.2)
    t2 = threading.Thread(target=opener, args=("B",))
    t2.start()
    t1.join()
    t2.join()

    winners = [v for v in outcomes.values() if isinstance(v, Hikv)]
    losers = [v for v in outcomes.values() if isinstance(v, ProgrammingError)]
    assert len(winners) == 1 and len(losers) == 1, outcomes
    close(winners[0])
    for suffix in ("", "-wal", "-shm"):
        path = db_path + suffix
        if os.path.exists(path):
            os.unlink(path)


def test_readonly_apply_not_blocked_by_inflight_write():
    """readonly applies skip the write lock: a read submitted while a write is
    in flight runs concurrently (WAL snapshot) instead of waiting for the
    write to finish"""
    import threading
    import time

    with temp_hikv_db(pool_size=2) as db:

        def slow_write(txn):
            set(txn, b"w", b"1")
            time.sleep(2.0)

        t = threading.Thread(target=lambda: apply(db, slow_write))
        t.start()
        time.sleep(0.3)  # let the writer take worker_lock and start its task
        t0 = time.monotonic()
        # the uncommitted write is invisible to the WAL reader
        assert apply(db, lambda cnx: query(cnx, b"w"), readonly=True) is None
        elapsed = time.monotonic() - t0
        t.join()
        assert elapsed < 1.5, f"readonly apply blocked {elapsed:.2f}s behind a write"


@pytest.mark.parametrize("outer_readonly", [True, False])
@pytest.mark.parametrize("inner_readonly", [True, False])
def test_reentrant_apply_readonly_matrix(outer_readonly, inner_readonly):
    """Full matrix of transaction x reentrant_apply readonly flags: a reentrant
    apply inherits the outer transaction's readonly (effective readonly is the
    OR of both flags), so a write inside it raises AssertionError exactly when
    either level is readonly, and commits only when both are read-write"""
    with temp_hikv_db(pool_size=1) as db:
        effective_readonly = outer_readonly or inner_readonly

        def inner(txn):
            assert txn.readonly == effective_readonly
            set(txn, b"pwned", b"1")
            return query(txn, b"pwned")

        def outer(txn):
            return apply(db, inner, readonly=inner_readonly)

        if effective_readonly:
            with pytest.raises(AssertionError):
                apply(db, outer, readonly=outer_readonly)
            # the failed write is rolled back, nothing is committed
            assert apply(db, lambda cnx: query(cnx, b"pwned"), readonly=True) is None
        else:
            assert apply(db, outer, readonly=outer_readonly) == b"1"
            assert apply(db, lambda cnx: query(cnx, b"pwned"), readonly=True) == b"1"


def test_close_keeps_file_reserved_while_worker_outlives_join(monkeypatch):
    """If a task outlives close()'s join timeout, the database file stays
    reserved: new() on the same path raises ProgrammingError instead of
    letting a second instance share the file with the still-running worker"""
    import threading
    import time

    import hikv as hikv_module

    monkeypatch.setattr(hikv_module, "_CLOSE_JOIN_TIMEOUT", 0.5)
    with tempfile.NamedTemporaryFile(suffix=".db", delete=False) as tmp:
        db_path = tmp.name
    try:
        db = new(db_path=db_path, pool_size=1)
        started = threading.Event()
        done = threading.Event()

        def slow(txn):
            started.set()
            time.sleep(1.5)
            done.set()

        t = threading.Thread(target=lambda: apply(db, slow), daemon=True)
        t.start()
        assert started.wait(timeout=5)  # the worker has picked up the task
        close(db)  # join times out after 0.5s; the worker is still running
        assert not done.is_set()
        with pytest.raises(ProgrammingError):
            new(db_path=db_path, pool_size=1)
        t.join(timeout=5)
        assert done.is_set()
    finally:
        for suffix in ("", "-wal", "-shm"):
            path = db_path + suffix
            if os.path.exists(path):
                os.unlink(path)


def test_bbh_rejects_padded_or_non_hex_strings():
    """A 64-char string with spaces passes bytes.fromhex (it ignores spaces)
    but decodes to <32 bytes; BBH must reject it so keys stay decodable"""
    with pytest.raises(ValueError):
        BBH("ab " * 20 + "abcd")  # 64 chars, only 44 hex digits
    with pytest.raises(ValueError):
        BBH("zz" * 32)
    with pytest.raises(ValueError):
        BBH("ab" * 33)  # 66 chars
    # canonical forms still accepted and equal
    raw = b"x" * 32
    assert BBH(raw) == BBH(raw.hex()) == BBH(raw.hex().upper())


def test_bbh_make_bypass_rejected_at_encode():
    """BBH._make bypasses __new__ validation; bytes_write must still reject
    malformed values so it can never emit an undecodable key"""
    with pytest.raises(ValueError):
        bytes_write((BBH._make(["ab " * 20 + "abcd"]),))
    with pytest.raises(ValueError):
        bytes_write((BBH._make([b"too short"]),))


def test_bbh_bytes_write_read_roundtrip_inside_tuple():
    b = BBH(b"y" * 32)
    assert bytes_read(bytes_write((b, "x"))) == (b, "x")


def test_nstore_repeated_variable_equality_is_type_strict():
    """(1, True) and (1, 1.0) must not match (x, x): the key encoding keeps
    types distinct, so repeated-Variable equality must too (Python's != would
    treat 1 == True == 1.0)"""
    with temp_hikv_db(pool_size=1) as db:
        nstore(db, "rel", 2)
        apply(db, nstore_add, "rel", (1, True))
        apply(db, nstore_add, "rel", (1, 1.0))
        apply(db, nstore_add, "rel", (2, 2))
        res = apply(
            db, lambda cnx: nstore_query(cnx, "rel", (Variable("x"), Variable("x")))
        )
        assert res == [{"x": 2}]


def test_nstore_repeated_variable_nan_matches_same_nan():
    """NaN equals itself by bit pattern in the encoding, so (nan, nan) matches
    (x, x) — plain != would reject it (NaN != NaN)"""
    nan = float("nan")
    with temp_hikv_db(pool_size=1) as db:
        nstore(db, "rel", 2)
        apply(db, nstore_add, "rel", (nan, nan))
        res = apply(
            db, lambda cnx: nstore_query(cnx, "rel", (Variable("x"), Variable("x")))
        )
        assert len(res) == 1


def test_txn_sqlite_refuses_transaction_control():
    """User code cannot COMMIT/ROLLBACK or switch journal mode through
    txn.sqlite mid-transaction; apply() atomicity still holds"""
    with temp_hikv_db(pool_size=1) as db:

        def sneaky(txn):
            set(txn, b"partial", b"1")
            with pytest.raises(ProgrammingError):
                txn.sqlite.execute("COMMIT")
            with pytest.raises(ProgrammingError):
                txn.sqlite.execute("PRAGMA journal_mode=DELETE")
            raise ValueError("boom")

        with pytest.raises(ValueError):
            apply(db, sneaky)
        # atomicity held: the partial write was rolled back with the txn
        assert apply(db, lambda cnx: query(cnx, b"partial"), readonly=True) is None

        # ordinary SQL through the guarded view still works
        apply(db, lambda cnx: set(cnx, b"k", b"v"))
        out = apply(
            db,
            lambda txn: txn.sqlite.execute(
                "SELECT value FROM kv_store WHERE key = ?", (b"k",)
            ).fetchone()[0],
            readonly=True,
        )
        assert out == b"v"
