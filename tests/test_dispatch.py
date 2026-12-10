import sqlite3
import tempfile
import unittest
import subprocess
import sys
import os
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path

from dispatch.store import initialize, record_dispatch
from dispatch.webhooks import accept_delivery


class DispatchTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.db = Path(self.tmp.name) / "dispatch.sqlite3"
        initialize(self.db)

    def rows(self):
        with closing(sqlite3.connect(self.db)) as conn:
            return conn.execute(
                "SELECT id, tenant_id, event_id, order_id FROM dispatch_requests ORDER BY id"
            ).fetchall()

    def test_accepts_delivery(self):
        dispatch_id = accept_delivery(self.db, {
            "tenant_id": "north", "event_id": "evt-1", "order_id": "order-1"
        })
        self.assertEqual(self.rows(), [(dispatch_id, "north", "evt-1", "order-1")])

    def test_accepts_distinct_orders(self):
        a = record_dispatch(self.db, "north", "evt-1", "order-1")
        b = record_dispatch(self.db, "north", "evt-2", "order-2")
        self.assertNotEqual(a, b)
        self.assertEqual(len(self.rows()), 2)

    def test_rejects_missing_fields(self):
        with self.assertRaises(ValueError):
            accept_delivery(self.db, {"tenant_id": "north", "event_id": "evt-1"})
        self.assertEqual(self.rows(), [])

    def test_initialization_preserves_existing_data(self):
        a = record_dispatch(self.db, "north", "evt-1", "order-1")
        initialize(self.db)
        self.assertEqual(self.rows(), [(a, "north", "evt-1", "order-1")])

    def test_idempotency_same_tenant_and_event(self):
        # First delivery
        id1 = accept_delivery(self.db, {
            "tenant_id": "north", "event_id": "evt-1", "order_id": "order-1"
        })
        # Second delivery (retry)
        id2 = accept_delivery(self.db, {
            "tenant_id": "north", "event_id": "evt-1", "order_id": "order-1"
        })
        self.assertEqual(id1, id2)
        self.assertEqual(len(self.rows()), 1)

    def test_distinct_events_same_order(self):
        # Different event IDs for the same order should be distinct
        id1 = accept_delivery(self.db, {
            "tenant_id": "north", "event_id": "evt-1", "order_id": "order-1"
        })
        id2 = accept_delivery(self.db, {
            "tenant_id": "north", "event_id": "evt-2", "order_id": "order-1"
        })
        self.assertNotEqual(id1, id2)
        self.assertEqual(len(self.rows()), 2)

    def test_distinct_tenants_same_event(self):
        # Same event ID for different tenants should be distinct
        id1 = accept_delivery(self.db, {
            "tenant_id": "north", "event_id": "evt-1", "order_id": "order-1"
        })
        id2 = accept_delivery(self.db, {
            "tenant_id": "south", "event_id": "evt-1", "order_id": "order-1"
        })
        self.assertNotEqual(id1, id2)
        self.assertEqual(len(self.rows()), 2)

    def test_historical_duplicates_return_earliest(self):
        # Manually seed duplicates to simulate historical data
        with closing(sqlite3.connect(self.db)) as conn:
            conn.execute(
                "INSERT INTO dispatch_requests (tenant_id, event_id, order_id) VALUES (?, ?, ?)",
                ("north", "evt-1", "order-1")
            )
            id_earliest = conn.execute("SELECT last_insert_rowid()").fetchone()[0]
            conn.execute(
                "INSERT INTO dispatch_requests (tenant_id, event_id, order_id) VALUES (?, ?, ?)",
                ("north", "evt-1", "order-1")
            )
            id_later = conn.execute("SELECT last_insert_rowid()").fetchone()[0]
            conn.commit()

        # New delivery should return the earliest ID and not create a new record
        id_result = accept_delivery(self.db, {
            "tenant_id": "north", "event_id": "evt-1", "order_id": "order-1"
        })
        self.assertEqual(id_result, id_earliest)
        self.assertEqual(len(self.rows()), 2)

    def test_concurrent_delivery_idempotency(self):
        # Use a ThreadPoolExecutor to simulate concurrent deliveries of the same event
        payload = {
            "tenant_id": "north", "event_id": "evt-concurrent", "order_id": "order-concurrent"
        }
        
        def call_accept():
            # We must pass the db path, which is a Path object. accept_delivery handles it.
            return accept_delivery(self.db, payload)

        with ThreadPoolExecutor(max_workers=10) as executor:
            futures = [executor.submit(call_accept) for _ in range(20)]
            results = [f.result() for f in futures]

        # All results should be the same ID
        self.assertEqual(len(set(results)), 1)
        # Only one record should have been created
        self.assertEqual(len(self.rows()), 1)

    def test_idempotency_across_process_restarts(self):
        # Simulate process restart by running the code in separate subprocesses
        # using the same database file.
        tenant, event, order = "north", "evt-restart", "order-restart"
        
        db_path = str(self.db)
        script = (
            f"import sys; "
            f"sys.path.append('.'); "
            f"from dispatch.store import record_dispatch; "
            f"print(record_dispatch('{db_path}', '{tenant}', '{event}', '{order}'))"
        )

        repo_root = Path(__file__).resolve().parent.parent
        env = os.environ.copy()
        env["PYTHONPATH"] = str(repo_root)

        # Process 1
        res1 = subprocess.run(
            [sys.executable, "-c", script],
            capture_output=True, text=True, check=True, env=env
        )
        id1 = int(res1.stdout.strip())

        # Process 2
        res2 = subprocess.run(
            [sys.executable, "-c", script],
            capture_output=True, text=True, check=True, env=env
        )
        id2 = int(res2.stdout.strip())

        self.assertEqual(id1, id2)
        self.assertEqual(len(self.rows()), 1)


if __name__ == "__main__":
    unittest.main()
