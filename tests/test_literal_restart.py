import sqlite3
import tempfile
import unittest
import subprocess
import sys
from pathlib import Path
from dispatch.store import initialize

class LiteralRestartTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.db = Path(self.tmp.name) / "restart_test.sqlite3"
        initialize(self.db)

    def run_dispatch_cli(self, tenant, event, order):
        # We use a small python snippet to call record_dispatch in a separate process
        script = f"""
import sys
from pathlib import Path
from dispatch.store import record_dispatch

db_path = sys.argv[1]
tenant = sys.argv[2]
event = sys.argv[3]
order = sys.argv[4]
print(record_dispatch(db_path, tenant, event, order))
"""
        result = subprocess.run(
            [sys.executable, "-c", script, str(self.db), tenant, event, order],
            capture_output=True,
            text=True,
            env={**{ "PYTHONPATH": f"./{self.tmp.parent}" if self.tmp.parent else "." }, "PYTHONPATH": "tapestry-demo-incident"}
        )
        if result.returncode != 0:
            raise RuntimeError(f"CLI failure: {result.stderr}")
        return int(result.stdout.strip())

    def test_idempotency_across_processes(self):
        tenant, event, order = "north", "evt-literal", "order-literal"
        
        # Ensure PYTHONPATH is set correctly for the subprocess
        import os
        repo_root = os.path.abspath("tapestry-demo-incident")
        env = os.environ.copy()
        env["PYTHONPATH"] = repo_root

        def call_process():
            script = "import sys; from dispatch.store import record_dispatch; print(record_dispatch(sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4]))"
            res = subprocess.run([sys.executable, "-c", script, str(self.db), tenant, event, order], 
                                 capture_output=True, text=True, env=env)
            return int(res.stdout.strip())

        id1 = call_process()
        id2 = call_process()
        
        self.assertEqual(id1, id2, "Dispatch ID must be identical across separate processes")
        
        with sqlite3.connect(self.db) as conn:
            count = conn.execute("SELECT COUNT(*) FROM dispatch_requests WHERE tenant_id = ? AND event_id = ?", (tenant, event)).fetchone()[0]
            self.assertEqual(count, 1, "Only one record should exist after multiple process calls")

if __name__ == "__main__":
    unittest.main()