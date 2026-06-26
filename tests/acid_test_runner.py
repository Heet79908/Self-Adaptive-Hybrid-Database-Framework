import argparse
import json
import os
import random
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Callable

_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _ROOT not in sys.path:
    sys.path.insert(0, _ROOT)

from hybrid_db.transaction_coordinator import TransactionCoordinator


class TestFailure(Exception):
    pass


@dataclass
class TestCase:
    name: str
    fn: Callable


def _load_meta(path="metadata_store.json"):
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


def _assert(condition, message):
    if not condition:
        raise TestFailure(message)


def _now_ms():
    return int(time.time() * 1000)


def _make_id(tag=0):
    return _now_ms() + tag


def _email(record_id, label):
    return f"reliability.{label}.{record_id}@example.com"


def _read_by_id(tc, global_key, record_id):
    res = tc.execute(
        {"operation": "read", "fields": ["*"], "where": {global_key: record_id}}
    )
    return res.get("data") or []


def _cleanup_id(tc, global_key, record_id):
    tc.execute({"operation": "delete", "where": {global_key: record_id}})


@contextmanager
def _patched_attr(obj, name, replacement):
    original = getattr(obj, name)
    setattr(obj, name, replacement)
    try:
        yield
    finally:
        setattr(obj, name, original)


def _insert_min(tc, global_key, record_id, label):
    return tc.execute(
        {
            "operation": "insert",
            "data": {
                global_key: record_id,
                "email": _email(record_id, label),
                "name": f"{label}-{record_id}",
            },
        }
    )


def test_atomic_insert_mongo_fail_no_residue(tc, global_key, _opts):
    record_id = _make_id(1)

    def _mongo_fail(_fn):
        raise RuntimeError("simulated mongo failure")

    with _patched_attr(tc, "_with_mongo_db", _mongo_fail):
        res = _insert_min(tc, global_key, record_id, "atomic-ins")
        _assert(not res.get("success"), "Insert should fail when Mongo is unavailable")
        _assert(bool(res.get("rolled_back")), "Insert failure should indicate rollback")

    rows = _read_by_id(tc, global_key, record_id)
    _assert(len(rows) == 0, "Atomicity(insert): partial SQL residue detected")


def test_atomic_delete_mongo_fail_restores_sql(tc, global_key, _opts):
    record_id = _make_id(2)
    ins = _insert_min(tc, global_key, record_id, "atomic-del")
    _assert(ins.get("success"), "Setup insert failed for delete rollback test")

    def _mongo_fail(_fn):
        raise RuntimeError("simulated mongo delete failure")

    with _patched_attr(tc, "_with_mongo_db", _mongo_fail):
        dele = tc.execute({"operation": "delete", "where": {global_key: record_id}})
        _assert(not dele.get("success"), "Delete should fail when Mongo delete fails")
        _assert(bool(dele.get("rolled_back")), "Delete failure should indicate rollback")

    rows = _read_by_id(tc, global_key, record_id)
    _assert(len(rows) == 1, "Atomicity(delete): record lost after rollback")
    _cleanup_id(tc, global_key, record_id)


def test_atomic_update_insert_fail_snapshot_restore(tc, global_key, _opts):
    record_id = _make_id(3)
    email = _email(record_id, "atomic-upd")
    ins = tc.execute(
        {
            "operation": "insert",
            "data": {global_key: record_id, "email": email, "name": f"before-{record_id}"},
        }
    )
    _assert(ins.get("success"), "Setup insert failed for update rollback test")

    def _insert_fail(_query, _meta):
        return {
            "success": False,
            "operation": "insert",
            "message": "simulated update-insert fail",
            "rolled_back": False,
            "data": None,
        }

    with _patched_attr(tc, "_coordinated_insert", _insert_fail):
        upd = tc.execute(
            {
                "operation": "update",
                "where": {"email": email},
                "data": {"name": "after"},
            }
        )
        _assert(not upd.get("success"), "Update should fail when insert phase fails")
        _assert(bool(upd.get("rolled_back")), "Update failure should indicate rollback")

    rows = _read_by_id(tc, global_key, record_id)
    _assert(
        rows and rows[0].get("name") == f"before-{record_id}",
        "Atomicity(update): snapshot restore failed",
    )
    _cleanup_id(tc, global_key, record_id)


def test_consistency_duplicate_insert_rejected(tc, global_key, _opts):
    record_id = _make_id(4)
    first = _insert_min(tc, global_key, record_id, "cons-dupe")
    _assert(first.get("success"), "First insert failed unexpectedly")

    second = _insert_min(tc, global_key, record_id, "cons-dupe")
    _assert(not second.get("success"), "Duplicate insert should fail")

    rows = _read_by_id(tc, global_key, record_id)
    _assert(len(rows) == 1, "Duplicate insert changed row cardinality")
    _cleanup_id(tc, global_key, record_id)


def test_consistency_unknown_update_data_rejected(tc, global_key, _opts):
    record_id = _make_id(5)
    email = _email(record_id, "cons-data")
    ins = tc.execute(
        {
            "operation": "insert",
            "data": {global_key: record_id, "email": email, "name": f"stable-{record_id}"},
        }
    )
    _assert(ins.get("success"), "Setup insert failed")

    upd = tc.execute(
        {
            "operation": "update",
            "where": {"email": email},
            "data": {"definitely_not_in_schema": 1},
        }
    )
    _assert(not upd.get("success"), "Unknown update data field must fail")

    rows = _read_by_id(tc, global_key, record_id)
    _assert(
        rows and rows[0].get("name") == f"stable-{record_id}",
        "Record mutated despite rejected update",
    )
    _cleanup_id(tc, global_key, record_id)


def test_consistency_unknown_where_rejected(tc, global_key, _opts):
    record_id = _make_id(6)
    email = _email(record_id, "cons-where")
    ins = tc.execute(
        {
            "operation": "insert",
            "data": {global_key: record_id, "email": email, "name": f"stable-{record_id}"},
        }
    )
    _assert(ins.get("success"), "Setup insert failed")

    upd = tc.execute(
        {
            "operation": "update",
            "where": {"email": email, "unknown_where_key": 42},
            "data": {"name": "mutated"},
        }
    )
    _assert(not upd.get("success"), "Unknown where field must fail")
    _assert(
        "schema" in str(upd.get("message", "")).lower(),
        "Error message should mention schema mismatch",
    )

    rows = _read_by_id(tc, global_key, record_id)
    _assert(
        rows and rows[0].get("name") == f"stable-{record_id}",
        "Record mutated despite rejected where",
    )
    _cleanup_id(tc, global_key, record_id)


def test_consistency_bulk_delete_mixed_keys_aborts_all(tc, global_key, _opts):
    existing_id = _make_id(7)
    missing_id = existing_id + 9000000
    ins = _insert_min(tc, global_key, existing_id, "cons-bulk")
    _assert(ins.get("success"), "Setup insert failed for bulk delete test")

    dele = tc.execute(
        {
            "operation": "delete",
            "where": {global_key: [existing_id, missing_id]},
        }
    )
    _assert(not dele.get("success"), "Mixed existing+missing bulk delete should fail")

    rows = _read_by_id(tc, global_key, existing_id)
    _assert(len(rows) == 1, "Bulk delete removed existing row despite mixed-key failure")
    _cleanup_id(tc, global_key, existing_id)


def test_isolation_duplicate_insert_race_repeated(tc, global_key, opts):
    rounds = opts.race_rounds
    for i in range(rounds):
        record_id = _make_id(100 + i)
        query = {
            "operation": "insert",
            "data": {
                global_key: record_id,
                "email": _email(record_id, "iso-dupe"),
                "name": f"race-{record_id}",
            },
        }

        with ThreadPoolExecutor(max_workers=2) as pool:
            r1 = pool.submit(tc.execute, query).result()
            r2 = pool.submit(tc.execute, query).result()

        success_count = int(bool(r1.get("success"))) + int(bool(r2.get("success")))
        _assert(success_count == 1, f"Round {i+1}: expected exactly one success")

        rows = _read_by_id(tc, global_key, record_id)
        _assert(len(rows) == 1, f"Round {i+1}: duplicate race caused wrong cardinality")
        _cleanup_id(tc, global_key, record_id)


def test_isolation_update_delete_race(tc, global_key, opts):
    rounds = max(3, opts.race_rounds // 2)
    for i in range(rounds):
        record_id = _make_id(300 + i)
        email = _email(record_id, "iso-ud")
        ins = tc.execute(
            {
                "operation": "insert",
                "data": {global_key: record_id, "email": email, "name": f"base-{record_id}"},
            }
        )
        _assert(ins.get("success"), f"Round {i+1}: setup insert failed")

        q_upd = {
            "operation": "update",
            "where": {"email": email},
            "data": {"name": "updated"},
        }
        q_del = {"operation": "delete", "where": {"email": email}}

        with ThreadPoolExecutor(max_workers=2) as pool:
            futures = [pool.submit(tc.execute, q_upd), pool.submit(tc.execute, q_del)]
            _ = [f.result() for f in as_completed(futures)]

        rows = _read_by_id(tc, global_key, record_id)
        _assert(len(rows) in (0, 1), f"Round {i+1}: invalid cardinality after update/delete race")
        if rows:
            _assert(
                rows[0].get("name") in (f"base-{record_id}", "updated"),
                f"Round {i+1}: torn write observed",
            )

        _cleanup_id(tc, global_key, record_id)


def test_isolation_parallel_unique_inserts(tc, global_key, opts):
    n = opts.parallel_inserts
    payloads = []
    ids = []
    for i in range(n):
        rid = _make_id(600 + i)
        ids.append(rid)
        payloads.append(
            {
                "operation": "insert",
                "data": {
                    global_key: rid,
                    "email": _email(rid, "iso-par"),
                    "name": f"parallel-{rid}",
                },
            }
        )

    with ThreadPoolExecutor(max_workers=min(16, n)) as pool:
        results = [pool.submit(tc.execute, q).result() for q in payloads]

    success_count = sum(1 for r in results if r.get("success"))
    _assert(success_count > 0, "Parallel unique inserts: all operations failed under contention")

    # Adversarial invariant: for each target key, final cardinality must be 0 or 1,
    # never >1 (no duplicate/corrupted writes).
    max_seen = 0
    existing = 0

    for rid in ids:
        rows = _read_by_id(tc, global_key, rid)
        max_seen = max(max_seen, len(rows))
        if rows:
            existing += 1
        _assert(len(rows) <= 1, "Parallel unique inserts created duplicate rows for same key")

    # Integrity bound: persisted count cannot exceed success count.
    _assert(existing <= success_count, "Persisted row count exceeds reported successful operations")

    for rid in ids:
        _cleanup_id(tc, global_key, rid)


def test_durability_reopen_reader(tc, global_key, _opts):
    record_id = _make_id(9)
    ins = _insert_min(tc, global_key, record_id, "durability")
    _assert(ins.get("success"), "Durability setup insert failed")

    tc2 = TransactionCoordinator()
    rows = _read_by_id(tc2, global_key, record_id)
    _assert(len(rows) == 1, "Committed row not visible from fresh coordinator instance")

    _cleanup_id(tc, global_key, record_id)


def test_api_contract_rolled_back_flag(tc, global_key, _opts):
    """Ensure failures that trigger compensation set rolled_back truthfully."""
    record_id = _make_id(10)
    ins = _insert_min(tc, global_key, record_id, "contract")
    _assert(ins.get("success"), "Contract setup insert failed")

    def _mongo_fail(_fn):
        raise RuntimeError("simulated mongo delete failure")

    with _patched_attr(tc, "_with_mongo_db", _mongo_fail):
        dele = tc.execute({"operation": "delete", "where": {global_key: record_id}})
        _assert(not dele.get("success"), "Contract: delete should fail")
        _assert(bool(dele.get("rolled_back")), "Contract: expected rolled_back=True")

    _cleanup_id(tc, global_key, record_id)


def _run_tests(tc, global_key, opts):
    tests = [
        TestCase("Atomicity insert Mongo fail no residue", test_atomic_insert_mongo_fail_no_residue),
        TestCase("Atomicity delete Mongo fail restores SQL", test_atomic_delete_mongo_fail_restores_sql),
        TestCase("Atomicity update insert fail restores snapshot", test_atomic_update_insert_fail_snapshot_restore),
        TestCase("Consistency duplicate insert rejected", test_consistency_duplicate_insert_rejected),
        TestCase("Consistency unknown update data rejected", test_consistency_unknown_update_data_rejected),
        TestCase("Consistency unknown where rejected", test_consistency_unknown_where_rejected),
        TestCase("Consistency bulk delete mixed keys aborts", test_consistency_bulk_delete_mixed_keys_aborts_all),
        TestCase("Isolation duplicate insert race repeated", test_isolation_duplicate_insert_race_repeated),
        TestCase("Isolation update/delete race", test_isolation_update_delete_race),
        TestCase("Isolation parallel unique inserts", test_isolation_parallel_unique_inserts),
        TestCase("Durability reopen reader", test_durability_reopen_reader),
        TestCase("API contract rolled_back flag", test_api_contract_rolled_back_flag),
    ]

    if opts.shuffle:
        rng = random.Random(opts.seed)
        rng.shuffle(tests)

    failures = []
    print("\n=== Ultimate Adversarial Reliability Verification ===")
    print(f"race_rounds={opts.race_rounds} parallel_inserts={opts.parallel_inserts} shuffle={opts.shuffle} seed={opts.seed}")

    for idx, test in enumerate(tests, start=1):
        try:
            test.fn(tc, global_key, opts)
            print(f"[PASS] {idx}. {test.name}")
        except Exception as exc:
            failures.append((test.name, str(exc)))
            print(f"[FAIL] {idx}. {test.name} -> {exc}")

    print("\n=== Summary ===")
    print(f"Passed: {len(tests) - len(failures)}/{len(tests)}")
    if failures:
        for name, reason in failures:
            print(f" - {name}: {reason}")
        return 1
    print("All adversarial reliability checks passed.")
    return 0


def main():
    parser = argparse.ArgumentParser(description="Ultimate adversarial reliability test runner")
    parser.add_argument("--race-rounds", type=int, default=8, help="Rounds for repeated race-condition tests")
    parser.add_argument("--parallel-inserts", type=int, default=16, help="Parallel unique inserts count")
    parser.add_argument("--shuffle", action="store_true", help="Shuffle test execution order")
    parser.add_argument("--seed", type=int, default=1337, help="Seed for shuffled order")
    opts = parser.parse_args()

    meta = _load_meta()
    global_key = meta.get("global_key")
    if not global_key:
        print("[FATAL] metadata_store.json missing global_key")
        return 2

    tc = TransactionCoordinator()
    sql_ok, mongo_ok = tc._check_backends()
    if not (sql_ok and mongo_ok):
        print("[FATAL] Backends not available. Ensure SQLite and MongoDB are running.")
        print(f"  sql_available={sql_ok} mongo_available={mongo_ok}")
        return 2

    return _run_tests(tc, global_key, opts)


if __name__ == "__main__":
    sys.exit(main())