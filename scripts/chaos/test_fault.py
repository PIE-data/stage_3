#!/usr/bin/env python3
"""Verify worker ownership before a controlled SIGKILL and event recording."""

import json
import os
from pathlib import Path
import subprocess
import shutil
import tempfile
import time
import unittest
from unittest.mock import patch
from types import SimpleNamespace

import fault


class WorkerFaultTests(unittest.TestCase):
    def test_run_local_restarts_selected_worker_without_restarting_survivor(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            script = root / "scripts/run-local.sh"
            script.parent.mkdir()
            shutil.copyfile(fault.ROOT / "scripts/run-local.sh", script)
            jar = root / "worker/target/worker.jar"
            jar.parent.mkdir(parents=True)
            jar.touch()
            java = root / "java"
            java.write_text("#!/usr/bin/env bash\nexec sleep 30\n")
            java.chmod(0o755)
            runtime = root / "runtime"
            config = root / "worker.env"
            config.write_text(f"RUN_DIR={runtime}\nJAVA_BIN={java}\nJAVA_HEAP_MAX=64m\nDESIGN=B\n"
                              "HTTP_BASE_PORT=7101\nPORT_STEP=10\nHZ_CLUSTER_NAME=test\nHZ_PORT=5701\n"
                              "HZ_PORT_COUNT=20\nNODE_ID=local\nWAIT_FOR_READY=0\n"
                              "WORKER_ROLES_LIST=(search crawl,index)\n")
            try:
                subprocess.run(["bash", str(script), str(config), "worker-1"], check=True, capture_output=True)
                first = int((runtime / "pids/worker-1.pid").read_text())
                subprocess.run(["bash", str(script), str(config), "worker-2"], check=True, capture_output=True)
                self.assertEqual(first, int((runtime / "pids/worker-1.pid").read_text()))
                self.assertNotEqual(first, int((runtime / "pids/worker-2.pid").read_text()))
                with self.assertRaises(subprocess.CalledProcessError):
                    subprocess.run(["bash", str(script), str(config), "worker-1"], check=True, capture_output=True)
                with self.assertRaises(subprocess.CalledProcessError):
                    subprocess.run(["bash", str(script), str(config), "worker-3"], check=True, capture_output=True)
            finally:
                for path in (runtime / "pids").glob("*.pid"):
                    try:
                        os.kill(int(path.read_text()), 9)
                    except ProcessLookupError:
                        pass

    def test_refuses_unsafe_cluster_without_force(self):
        with tempfile.TemporaryDirectory() as temporary:
            runtime = Path(temporary)
            proc = self.worker(runtime)
            try:
                with patch.object(fault, "inspect_node", return_value=[{"safe": False}]):
                    with self.assertRaisesRegex(ValueError, "safe=false"):
                        fault.kill(runtime, "worker-1", "B", "local")
                self.assertIsNone(proc.poll())
                with patch.object(fault, "inspect_node", side_effect=AssertionError("force must skip safety")):
                    fault.kill(runtime, "worker-1", "B", "local", force=True)
                proc.wait(timeout=3)
            finally:
                if proc.poll() is None:
                    proc.kill()
                    proc.wait()

    def test_two_nodes_one_event_and_preflight_all_hosts(self):
        with tempfile.TemporaryDirectory() as temporary:
            run = Path(temporary)
            (run / "run.json").write_text("{}\n")
            (run / "events.jsonl").touch()
            args = SimpleNamespace(action="kill-node", node=["lab-1", "lab-2"], mode="cluster", design="B",
                                   hosts=run / "hosts.json", local_node=None, remote_root="/home/user/stage_3",
                                   ssh_user=None, worker=None, force=False, include_consul=False, run_dir=run)
            args.hosts.write_text('{"lab-1":"192.168.1.10","lab-2":"192.168.1.11","lab-3":"192.168.1.12"}')
            calls = []

            def invoke(_, node, action, workers=None):
                calls.append((node, action))
                if action == "_inspect-node":
                    return [{"node": node, "safe": True}]
                return [{"node": node, "worker": "worker-1", "pid": 100 if node == "lab-1" else 200}]

            with patch.object(fault, "invoke_node", side_effect=invoke):
                row = fault.coordinate(args)
            self.assertEqual("fault", row["phase"])
            self.assertEqual([100, 200], [item["pid"] for item in row["processes"]])
            self.assertIn(("lab-3", "_inspect-node"), calls)
            self.assertEqual(1, len((run / "events.jsonl").read_text().splitlines()))

    def test_preflight_refuses_unsafe_survivor(self):
        with tempfile.TemporaryDirectory() as temporary:
            run = Path(temporary)
            args = SimpleNamespace(action="kill-node", node=["lab-1"], mode="cluster", design="B",
                                   hosts=run / "hosts.json", local_node=None, remote_root="/tmp/stage_3",
                                   ssh_user=None, worker=None, force=False, include_consul=False, run_dir=None)
            args.hosts.write_text('{"lab-1":"192.168.1.10","lab-2":"192.168.1.11"}')
            calls = []

            def invoke(_, node, action, workers=None):
                calls.append(action)
                return [{"safe": node != "lab-2"}]

            with patch.object(fault, "invoke_node", side_effect=invoke):
                with self.assertRaisesRegex(ValueError, "safe=false"):
                    fault.coordinate(args)
            self.assertEqual(["_inspect-node", "_inspect-node"], calls)

    def test_restart_reuses_config_and_archives_previous_log(self):
        with tempfile.TemporaryDirectory() as temporary:
            runtime = Path(temporary)
            (runtime / "workers/pids").mkdir(parents=True)
            (runtime / "workers/pids/worker-2.pid").write_text("120\n")
            log = runtime / "workers/logs/worker-2.log"
            log.parent.mkdir()
            log.write_text("fault evidence\n")
            config = runtime / "worker.env"
            config.write_text("WORKER_ROLES_LIST=(search search)\n")
            new = {"pid": 900, "node": "lab-1", "worker": "worker-2", "design": "B"}
            with patch.object(fault, "manifest", return_value=({}, ["worker-1", "worker-2"])), \
                 patch.object(fault, "target", side_effect=[ValueError("dead"), new]), \
                 patch.object(fault.subprocess, "run") as launch:
                result = fault.restart_workers(runtime, ["worker-2"], "B", "lab-1")
            launch.assert_called_once_with(["bash", str(fault.ROOT / "scripts/run-local.sh"),
                                            str(config), "worker-2"], check=True)
            self.assertEqual(900, result[0]["pid"])
            self.assertEqual("fault evidence\n", Path(result[0]["prior_log"]).read_text())
            self.assertGreater(result[0]["recovery_start_ns"], 0)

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
                with patch.object(fault, "inspect_node", return_value=[{"safe": True}]):
                    row = fault.kill(runtime, "worker-1", "B", "local", run)
                proc.wait(timeout=3)
                self.assertEqual(-9, proc.returncode)
                self.assertEqual("SIGKILL", row["action"])
                self.assertEqual("fault", row["phase"])
                self.assertEqual(proc.pid, row["processes"][0]["pid"])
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
