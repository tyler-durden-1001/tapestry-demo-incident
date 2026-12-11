import sqlite3
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from dispatch.store import initialize, record_dispatch

class ConcurrencyTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.db = Path(self.tmp.name) / "dispatch.sqlite3"
        initialize(self.db)

    def test_concurrent_dispatch_idempotency(self):
        # Run multiple iterations to eliminate flakiness
        for i in range(10):
            tenant_id = "north"
            event_id = f"evt-concurrent-{i}"
            order_id = "order-concurrent"
            
            def do_record():
                return record_dispatch(self.db, tenant_id, event_id, order_id)

            # Simulate many concurrent requests for the same event
            with ThreadPoolExecutor(max_workers=10) as executor:
                futures = [executor.submit(do_record) for _ in range(20)]
                results = [f.result() for f in futures]

            # All results should be the same
            first_id = results[0]
            for res_id in results:
                self.assertEqual(res_id, first_id, f"Iteration {i}: Detected duplicate dispatch ID: {res_id} != {first_id}")

            # Only one record should exist in the database
            with sqlite3.connect(self.db) as conn:
                count = conn.execute(
                    "SELECT COUNT(*) FROM dispatch_requests WHERE tenant_id = ? AND event_id = ?",
                    (tenant_id, event_id)
                ).fetchone()[0]
                self.assertEqual(count, 1, f"Iteration {i}: Expected 1 record, found {count}")

if __name__ == "__main__":
    unittest.main()
