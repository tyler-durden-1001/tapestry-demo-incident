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

    def test_record_dispatch_duplicate(self):
        """Repeated deliveries with the same tenant/event return original ID."""
        id1 = record_dispatch(self.db, "north", "evt-1", "order-1")
        id2 = record_dispatch(self.db, "north", "evt-1", "order-1")
        self.assertEqual(id1, id2)
        self.assertEqual(len(self.rows()), 1)

    def test_record_dispatch_historical_duplicates(self):
        """If historical duplicates exist, use the earliest ID and create no new records."""
        with closing(sqlite3.connect(self.db)) as conn:
            with conn:
                conn.execute(
                    "INSERT INTO dispatch_requests (id, tenant_id, event_id, order_id) VALUES (?, ?, ?, ?)",
                    (10, "north", "evt-1", "order-1")
                )
                conn.execute(
                    "INSERT INTO dispatch_requests (id, tenant_id, event_id, order_id) VALUES (?, ?, ?, ?)",
                    (20, "north", "evt-1", "order-1")
                )
        
        # Should return 10 (earliest) and not insert a new record
        res_id = record_dispatch(self.db, "north", "evt-1", "order-1")
        self.assertEqual(res_id, 10)
        self.assertEqual(len(self.rows()), 2)

    def test_record_dispatch_concurrency(self):
        """Concurrent deliveries with same tenant/event do not create duplicate records."""
        tenant, event, order = "north", "evt-concurrent", "order-concurrent"
        
        def call_record():
            return record_dispatch(self.db, tenant, event, order)

        with ThreadPoolExecutor(max_workers=10) as executor:
            futures = [executor.submit(call_record) for _ in range(20)]
            results = [f.result() for f in futures]

        # All should return the same ID
        self.assertTrue(all(r == results[0] for r in results))
        # Only one record should have been created
        self.assertEqual(len(self.rows()), 1)

    def test_record_dispatch_persistence(self):
        """Duplicate check works across process/connection restarts."""
        id1 = record_dispatch(self.db, "north", "evt-persist", "order-persist")
        
        # id1 was created. Now we call it again. 
        # record_dispatch opens its own connection, simulating a restart if we use the same db_path.
        id2 = record_dispatch(self.db, "north", "evt-persist", "order-persist")
        self.assertEqual(id1, id2)
        self.assertEqual(len(self.rows()), 1)

    def test_record_dispatch_process_restart(self):
        """Verify duplicate check works across actual process boundaries."""
        tenant, event, order = "north", "evt-restart", "order-restart"
        
        # Use a script to record the first dispatch in a separate process
        script = f"from dispatch.store import record_dispatch; print(record_dispatch(r'{self.db}', '{tenant}', '{event}', '{order}'))"
        
        # We must ensure the subprocess can find the 'dispatch' package
        # We use the project root relative to this file
        project_root = Path(__file__).parent.parent.absolute()
        env = os.environ.copy()
        env["PYTHONPATH"] = str(project_root)
        
        res = subprocess.run(
            [sys.executable, "-c", script],
            capture_output=True,
            text=True,
            env=env
        )
        
        if res.returncode != 0:
            self.fail(f"Subprocess failed: {res.stderr}")
            
        id1 = int(res.stdout.strip())
        
        # Now record it again in the current process
        id2 = record_dispatch(self.db, tenant, event, order)
        
        self.assertEqual(id1, id2)
        self.assertEqual(len(self.rows()), 1)


if __name__ == "__main__":
    unittest.main()
