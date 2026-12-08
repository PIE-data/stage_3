#!/usr/bin/env python3
"""Verify worker ownership before a controlled SIGKILL and event recording."""

import json
import os
from pathlib import Path
import subprocess
import tempfile
import time
import unittest

import fault


class WorkerFaultTests(unittest.TestCase):
    def test_rejects_mismatched_deployment_without_killing(self):
        with tempfile.TemporaryDirectory() as temporary:
            runtime = Path(temporary)
            proc = self.worker(runtime)
            try:
                self.assertRaises(ValueError, fault.target, runtime, "worker-1", "A", "local")
                self.assertIsNone(proc.poll())
            finally:
                proc.kill()
                proc.wait()

    def test_kills_owned_worker_and_records_event(self):
        with tempfile.TemporaryDirectory() as temporary:
            runtime = Path(temporary) / "deployment"
            run = Path(temporary) / "run"
            run.mkdir()
            (run / "run.json").write_text("{}\n")
            (run / "events.jsonl").touch()
            proc = self.worker(runtime)
            try:
                self.assertEqual(proc.pid, fault.target(runtime, "worker-1", "B", "local")["pid"])
                row = fault.kill(runtime, "worker-1", "B", "local", run)
                proc.wait(timeout=3)
                self.assertEqual(-9, proc.returncode)
                self.assertEqual("SIGKILL", row["action"])
                self.assertEqual("fault", row["phase"])
                self.assertEqual(row, json.loads((run / "events.jsonl").read_text()))
            finally:
                if proc.poll() is None:
                    proc.kill()
                    proc.wait()

    def worker(self, runtime):
        (runtime / "workers/pids").mkdir(parents=True)
        data_dir = runtime / "workers/data/worker-1"
        jar = fault.ROOT / "worker/target/worker.jar"
        env = dict(os.environ, DATA_DIR=str(data_dir), DESIGN="B", NODE_ID="local", WORKER_ROLES="search")
        # A harmless process with matching argv/environment tests ownership and signaling.
        proc = subprocess.Popen(["bash", "-c", "exec -a java python3 -c 'import time; time.sleep(60)' -jar \"$1\"",
                                 "bash", str(jar)], env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        (runtime / "workers/pids/worker-1.pid").write_text(str(proc.pid) + "\n")
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            try:
                fault.target(runtime, "worker-1", "B", "local")
                return proc
            except ValueError:
                time.sleep(0.01)
        proc.kill()
        proc.wait()
        self.fail("Test worker did not start")


if __name__ == "__main__":
    unittest.main()
