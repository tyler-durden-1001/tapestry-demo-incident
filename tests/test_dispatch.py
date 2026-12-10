import sqlite3
import tempfile
import unittest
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

    def test_idempotency_same_tenant_event(self):
        """Repeated deliveries with same tenant and event ID should return the original ID."""
        a = record_dispatch(self.db, "north", "evt-1", "order-1")
        b = record_dispatch(self.db, "north", "evt-1", "order-1")
        self.assertEqual(a, b, "Duplicate delivery should return the same ID")
        self.assertEqual(len(self.rows()), 1, "Duplicate delivery should not create a new record")

    def test_distinct_tenants_same_event(self):
        """Event IDs are only unique within a tenant."""
        a = record_dispatch(self.db, "north", "evt-1", "order-1")
        b = record_dispatch(self.db, "south", "evt-1", "order-1")
        self.assertNotEqual(a, b, "Same event ID for different tenants should be distinct")
        self.assertEqual(len(self.rows()), 2)

    def test_distinct_events_same_order(self):
        """Different event IDs for the same order must remain distinct."""
        a = record_dispatch(self.db, "north", "evt-1", "order-1")
        b = record_dispatch(self.db, "north", "evt-2", "order-1")
        self.assertNotEqual(a, b, "Different events for same order should be distinct")
        self.assertEqual(len(self.rows()), 2)

    def test_historical_duplicates(self):
        """If historical duplicates exist, use the earliest existing dispatch ID."""
        # Manually insert duplicates to simulate historical data
        with closing(sqlite3.connect(self.db)) as conn:
            with conn:
                conn.execute("INSERT INTO dispatch_requests (tenant_id, event_id, order_id) VALUES (?, ?, ?)", ("north", "evt-1", "order-1"))
                conn.execute("INSERT INTO dispatch_requests (tenant_id, event_id, order_id) VALUES (?, ?, ?)", ("north", "evt-1", "order-1"))
        
        rows = self.rows()
        earliest_id = rows[0][0]
        
        # Now try to record the same event
        res_id = record_dispatch(self.db, "north", "evt-1", "order-1")
        self.assertEqual(res_id, earliest_id, "Should return the earliest ID for existing duplicates")
        self.assertEqual(len(self.rows()), 2, "Should not create a new record if duplicates exist")

    def test_concurrent_delivery(self):
        """Concurrent deliveries should not create duplicates."""
        def deliver():
            return record_dispatch(self.db, "north", "evt-concurrent", "order-concurrent")

        with ThreadPoolExecutor(max_workers=10) as executor:
            results = list(executor.map(lambda f: f(), [deliver]*20))

        first_id = results[0]
        for res_id in results:
            self.assertEqual(res_id, first_id, "All concurrent deliveries should return the same ID")
        
        self.assertEqual(len([r for r in self.rows() if r[2] == "evt-concurrent"]), 1, "Concurrent deliveries should create only one record")


if __name__ == "__main__":
    unittest.main()
