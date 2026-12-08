import sqlite3
import tempfile
import unittest
import threading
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

    def test_sequential_idempotency(self):
        payload = {"tenant_id": "north", "event_id": "evt-1", "order_id": "order-1"}
        id1 = accept_delivery(self.db, payload)
        id2 = accept_delivery(self.db, payload)
        self.assertEqual(id1, id2)
        self.assertEqual(len(self.rows()), 1)

    def test_concurrent_idempotency(self):
        payload = {"tenant_id": "north", "event_id": "evt-1", "order_id": "order-1"}
        results = []
        def deliver():
            results.append(accept_delivery(self.db, payload))

        threads = [threading.Thread(target=deliver) for _ in range(10)]
        for t in threads: t.start()
        for t in threads: t.join()

        self.assertEqual(len(set(results)), 1)
        self.assertEqual(len(self.rows()), 1)

    def test_historical_duplicates(self):
        # Seed historical duplicates manually into the DB
        with closing(sqlite3.connect(self.db)) as conn:
            conn.execute("INSERT INTO dispatch_requests (tenant_id, event_id, order_id) VALUES ('north', 'evt-1', 'order-1')")
            id_earliest = conn.execute("SELECT last_insert_rowid()").fetchone()[0]
            conn.execute("INSERT INTO dispatch_requests (tenant_id, event_id, order_id) VALUES ('north', 'evt-1', 'order-1')")
            conn.commit()

        payload = {"tenant_id": "north", "event_id": "evt-1", "order_id": "order-1"}
        dispatch_id = accept_delivery(self.db, payload)
        
        self.assertEqual(dispatch_id, id_earliest)
        # Ensure no new records were created
        self.assertEqual(len(self.rows()), 2)

    def test_idempotency_after_restart(self):
        payload = {"tenant_id": "north", "event_id": "evt-1", "order_id": "order-1"}
        id1 = accept_delivery(self.db, payload)
        
        # Simulate restart by re-initializing store
        initialize(self.db)
        
        id2 = accept_delivery(self.db, payload)
        self.assertEqual(id1, id2)
        self.assertEqual(len(self.rows()), 1)


if __name__ == "__main__":
    unittest.main()
