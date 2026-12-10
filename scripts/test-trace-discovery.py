#!/usr/bin/env python3
"""Regression checks for the local discovery trace's completion condition."""

from copy import deepcopy
from pathlib import Path
import runpy
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch


trace = runpy.run_path(str(Path(__file__).with_name("trace-discovery.py")))
baseline_restored = trace["baseline_restored"]
active_gateway = trace["active_gateway"]


class BaselineRestoredTest(unittest.TestCase):
    def test_discovers_gateway_started_by_local_deployment(self):
        with tempfile.TemporaryDirectory() as temporary:
            home = Path(temporary)
            runtime = home / "s3-cluster/local-a-andrea/gateway/current"
            runtime.mkdir(parents=True)
            process = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(20)",
                                        str(runtime), "nginx"])
            try:
                (runtime / "nginx.pid").write_text(str(process.pid))
                with patch.object(Path, "home", return_value=home):
                    self.assertEqual(runtime, active_gateway())
            finally:
                process.terminate()
                process.wait(timeout=3)

    def setUp(self):
        self.members = [
            {"worker_id": "one", "http": "127.0.0.1:7111", "roles": "index,search"},
            {"worker_id": "two", "http": "127.0.0.1:7121", "roles": "crawl,search"},
        ]
        self.row = {
            "status": 200,
            "seed_cluster": {"safe": True, "members": deepcopy(self.members)},
            "configured_backends": ["127.0.0.1:7111", "127.0.0.1:7121"],
            "services": [
                {"Service": {"ID": name, "Meta": {"worker_id": name}},
                 "Checks": [{"CheckID": name + suffix, "Status": "passing"}
                            for suffix in ("-live", "-ready")]}
                for name in ("one", "two")
            ],
        }

    def test_complete_baseline(self):
        self.assertTrue(baseline_restored(self.row, self.members))

    def test_stale_critical_readiness_despite_successful_query(self):
        # The first real local trace ended in this state before Consul caught up.
        self.row["services"][0]["Checks"][1]["Status"] = "critical"
        self.assertFalse(baseline_restored(self.row, self.members))

    def test_duplicate_registration_cannot_replace_missing_worker(self):
        self.row["services"][1] = deepcopy(self.row["services"][0])
        self.assertFalse(baseline_restored(self.row, self.members))

    def test_missing_check(self):
        self.row["services"][0]["Checks"].pop()
        self.assertFalse(baseline_restored(self.row, self.members))

    def test_gateway_still_contains_extra_worker(self):
        self.row["configured_backends"].append("127.0.0.1:7201")
        self.assertFalse(baseline_restored(self.row, self.members))

    def test_gateway_missing_original_search_worker(self):
        self.row["configured_backends"].pop()
        self.assertFalse(baseline_restored(self.row, self.members))

    def test_cluster_has_not_removed_extra_member(self):
        self.row["seed_cluster"]["members"].append({"worker_id": "extra"})
        self.assertFalse(baseline_restored(self.row, self.members))

    def test_unsafe_cluster(self):
        self.row["seed_cluster"]["safe"] = False
        self.assertFalse(baseline_restored(self.row, self.members))

    def test_unsuccessful_query(self):
        self.row["status"] = 503
        self.assertFalse(baseline_restored(self.row, self.members))


if __name__ == "__main__":
    unittest.main()
