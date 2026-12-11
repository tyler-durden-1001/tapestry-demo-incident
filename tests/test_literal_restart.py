import sqlite3
import tempfile
import unittest
import subprocess
import sys
import os
from pathlib import Path
from dispatch.store import initialize

class LiteralRestartTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.db = Path(self.tmp.name) / "restart_test.sqlite3"
        initialize(self.db)

    def test_idempotency_across_processes(self):
        tenant, event, order = "north", "evt-literal", "order-literal"
        
        # Resolve the repository root relative to this test file's location
        # File: tapestry-demo-incident/tests/test_literal_restart.py
        # Root: tapestry-demo-incident/
        test_file_path = Path(__file__).resolve()
        repo_root = str(test_file_path.parent.parent)
        
        env = os.environ.copy()
        env["PYTHONPATH"] = repo_root

        def call_process():
            script = "import sys; from dispatch.store import record_dispatch; print(record_dispatch(sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4]))"
            res = subprocess.run([sys.executable, "-c", script, str(self.db), tenant, event, order], 
                                 capture_output=True, text=True, env=env)
            if res.returncode != 0:
                raise RuntimeError(f"Subprocess failure: {res.stderr}")
            return int(res.stdout.strip())

        id1 = call_process()
        id2 = call_process()
        
        self.assertEqual(id1, id2, "Dispatch ID must be identical across separate processes")
        
        with sqlite3.connect(self.db) as conn:
            count = conn.execute("SELECT COUNT(*) FROM dispatch_requests WHERE tenant_id = ? AND event_id = ?", (tenant, event)).fetchone()[0]
            self.assertEqual(count, 1, "Only one record should exist after multiple process calls")

if __name__ == "__main__":
    unittest.main()