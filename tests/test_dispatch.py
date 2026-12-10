import sqlite3
import tempfile
import unittest
import concurrent.futures
from contextlib import closing
from pathlib import Path
from multiprocessing import Process, Queue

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

    def test_repeated_deliveries(self):
        id1 = record_dispatch(self.db, "north", "evt-1", "order-1")
        id2 = record_dispatch(self.db, "north", "evt-1", "order-1")
        self.assertEqual(id1, id2)
        self.assertEqual(len(self.rows()), 1)

    def test_persistence_across_process_restarts(self):
        def worker(db_path, tenant_id, event_id, order_id, queue):
            try:
                res = record_dispatch(db_path, tenant_id, event_id, order_id)
                queue.put(res)
            except Exception as e:
                queue.put(e)

        # First recording
        id1 = record_dispatch(self.db, "north", "evt-restart", "order-restart")

        # Second recording in a separate process to simulate a restart
        q = Queue()
        p = Process(target=worker, args=(str(self.db), "north", "evt-restart", "order-restart", q))
        p.start()
        id2 = q.get()
        p.join()

        self.assertEqual(p.exitcode, 0, "Worker process should exit successfully")
        self.assertEqual(id1, id2, "Dispatch ID should be persistent across processes")
        self.assertEqual(len(self.rows()), 1, "No duplicate record should be created across processes")

    def test_historical_duplicates(self):
        # Manually insert duplicates
        with closing(sqlite3.connect(self.db)) as conn:
            with conn:
                conn.execute(
                    "INSERT INTO dispatch_requests (id, tenant_id, event_id, order_id) VALUES (10, 'north', 'evt-1', 'order-1')"
                )
                conn.execute(
                    "INSERT INTO dispatch_requests (id, tenant_id, event_id, order_id) VALUES (20, 'north', 'evt-1', 'order-1')"
                )
        
        dispatch_id = record_dispatch(self.db, "north", "evt-1", "order-1")
        self.assertEqual(dispatch_id, 10)
        self.assertEqual(len(self.rows()), 2)

    def test_distinct_events_same_order(self):
        id1 = record_dispatch(self.db, "north", "evt-1", "order-1")
        id2 = record_dispatch(self.db, "north", "evt-2", "order-1")
        self.assertNotEqual(id1, id2)
        self.assertEqual(len(self.rows()), 2)

    def test_concurrent_deliveries(self):
        def deliver():
            return record_dispatch(self.db, "north", "evt-concurrent", "order-concurrent")
        
        with concurrent.futures.ThreadPoolExecutor(max_workers=10) as executor:
            futures = [executor.submit(deliver) for _ in range(20)]
            results = [f.result() for f in futures]
        
        self.assertEqual(len(set(results)), 1)
        self.assertEqual(len(self.rows()), 1)


if __name__ == "__main__":
    unittest.main()
