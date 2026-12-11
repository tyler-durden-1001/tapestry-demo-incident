import sqlite3
import tempfile
import unittest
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

    def test_idempotency_same_event(self):
        # Repeated deliveries with same tenant and event must return same ID
        payload = {"tenant_id": "north", "event_id": "evt-1", "order_id": "order-1"}
        id1 = accept_delivery(self.db, payload)
        id2 = accept_delivery(self.db, payload)
        self.assertEqual(id1, id2)
        self.assertEqual(len(self.rows()), 1)

    def test_idempotency_different_tenants_same_event(self):
        # Event IDs are only unique within a tenant
        payload1 = {"tenant_id": "north", "event_id": "evt-1", "order_id": "order-1"}
        payload2 = {"tenant_id": "south", "event_id": "evt-1", "order_id": "order-2"}
        id1 = accept_delivery(self.db, payload1)
        id2 = accept_delivery(self.db, payload2)
        self.assertNotEqual(id1, id2)
        self.assertEqual(len(self.rows()), 2)

    def test_idempotency_same_tenant_different_events(self):
        # Different event IDs must remain distinct
        payload1 = {"tenant_id": "north", "event_id": "evt-1", "order_id": "order-1"}
        payload2 = {"tenant_id": "north", "event_id": "evt-2", "order_id": "order-1"}
        id1 = accept_delivery(self.db, payload1)
        id2 = accept_delivery(self.db, payload2)
        self.assertNotEqual(id1, id2)
        self.assertEqual(len(self.rows()), 2)

    def test_idempotency_historical_duplicates(self):
        # If historical duplicates exist, use the earliest ID and don't create another
        with closing(sqlite3.connect(self.db)) as conn:
            with conn:
                conn.execute(
                    "INSERT INTO dispatch_requests (tenant_id, event_id, order_id) VALUES (?, ?, ?)",
                    ("north", "evt-1", "order-1")
                )
                conn.execute(
                    "INSERT INTO dispatch_requests (tenant_id, event_id, order_id) VALUES (?, ?, ?)",
                    ("north", "evt-1", "order-1")
                )
        
        # There are now 2 records. We expect the ID of the first one.
        rows = self.rows()
        first_id = rows[0][0]
        self.assertEqual(len(rows), 2)

        payload = {"tenant_id": "north", "event_id": "evt-1", "order_id": "order-1"}
        result_id = accept_delivery(self.db, payload)
        
        self.assertEqual(result_id, first_id)
        self.assertEqual(len(self.rows()), 2)

    def test_idempotency_process_restart(self):
        # Simulate process restart orconnection closure by calling record_dispatch
        # multiple times. Since record_dispatch opens a new connection on every call,
        # this verifies idempotency across different connection lifecycles.
        tenant, event, order = "north", "evt-restart", "order-restart"
        id1 = record_dispatch(self.db, tenant, event, order)
        id2 = record_dispatch(self.db, tenant, event, order)
        self.assertEqual(id1, id2, "Dispatch ID must be identical after simulated restart")
        self.assertEqual(len(self.rows()), 1, "No duplicate records should be created")


if __name__ == "__main__":
    unittest.main()
