"""Verify participant limit helpers without modifying profiles.csv."""
import importlib.util
import os
import sys
import threading
import tempfile
import csv

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, BASE_DIR)

# Load app module
spec = importlib.util.spec_from_file_location("app", os.path.join(BASE_DIR, "app.py"))
app_module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(app_module)


def make_rows(n):
    return [{"profile_id": f"P{i:04d}", "name": f"Child{i}"} for i in range(n)]


def test_thresholds():
    assert app_module.count_participant_records(make_rows(998)) == 998
    assert not app_module.participant_limit_reached(make_rows(998))

    assert app_module.count_participant_records(make_rows(999)) == 999
    assert not app_module.participant_limit_reached(make_rows(999))

    assert app_module.count_participant_records(make_rows(1000)) == 1000
    assert app_module.participant_limit_reached(make_rows(1000))

    assert app_module.participant_limit_reached(make_rows(1001))


def test_concurrent_insertion_only_one_succeeds():
    """Simulate two writers at 999 records; only one may pass the limit gate."""
    rows = make_rows(999)
    lock = threading.Lock()
    results = []

    def attempt_insert(worker_id):
        with lock:
            if app_module.participant_limit_reached(rows):
                results.append(("rejected", worker_id))
                return
            rows.append({"profile_id": f"NEW{worker_id}", "name": "New"})
            results.append(("inserted", worker_id))

    t1 = threading.Thread(target=attempt_insert, args=(1,))
    t2 = threading.Thread(target=attempt_insert, args=(2,))
    t1.start()
    t2.start()
    t1.join()
    t2.join()

    inserted = [r for r in results if r[0] == "inserted"]
    rejected = [r for r in results if r[0] == "rejected"]
    assert len(inserted) == 1
    assert len(rejected) == 1
    assert len(rows) == 1000


def test_existing_count_below_limit():
    current = app_module.count_participant_records()
    assert current < app_module.MAX_PARTICIPANT_RECORDS, (
        f"Expected existing data below limit, got {current}"
    )


if __name__ == "__main__":
    test_thresholds()
    test_concurrent_insertion_only_one_succeeds()
    test_existing_count_below_limit()
    print("All participant limit tests passed.")
    print(f"Current participant count: {app_module.count_participant_records()}")
