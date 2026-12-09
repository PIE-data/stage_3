#!/usr/bin/env python3
"""Check resource arithmetic, process lifetimes, capture parsing and a live /proc run."""

import csv
from contextlib import redirect_stdout
import io
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

import monitor


class ResourceTest(unittest.TestCase):
    def test_stat_command_with_parentheses(self):
        fields = ["S"] + ["0"] * 21
        for index, value in ((1, 4), (11, 150), (12, 50), (17, 7), (19, 900), (21, 20)):
            fields[index] = str(value)
        parsed = monitor.proc_stat("123 (worker ) with spaces) " + " ".join(fields))
        self.assertEqual((parsed["ppid"], parsed["ticks"], parsed["threads"], parsed["start_ticks"]), (4, 200, 7, 900))
        self.assertEqual(parsed["rss_bytes"], 20 * monitor.PAGE_SIZE)

    def test_cpu_more_than_one_core_and_pid_reuse(self):
        before = {"ticks": 100, "start_ticks": 1}
        current = {"ticks": 400, "start_ticks": 1}
        self.assertEqual(monitor.cpu_percent(current, before, 2, ticks=100), 150)
        current["start_ticks"] = 2
        self.assertIsNone(monitor.cpu_percent(current, before, 2, ticks=100))
        self.assertIsNone(monitor.cpu_percent(current, None, 2))

    def test_network_interfaces_and_reset(self):
        text = "header\nheader\n lo: 100 1 0 2 0 0 0 0 200 1 0 3 0 0 0 0\n"
        self.assertEqual(monitor.network_stat(text)["lo"], {"rx_bytes": 100, "tx_bytes": 200, "rx_drops": 2, "tx_drops": 3})
        self.assertEqual(monitor.rate(300, 100, 2), 100)
        self.assertIsNone(monitor.rate(50, 100, 2))
        self.assertIsNone(monitor.rate(50, None, 2))

    def test_host_does_not_double_count_guest_time(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            (root / "stat").write_text("cpu 100 20 30 400 50 6 7 8 99 88\n")
            (root / "meminfo").write_text("MemTotal: 1000 kB\nMemAvailable: 600 kB\n")
            result = monitor.host_stat(root)
            self.assertEqual(result["ticks"], 621)
            self.assertEqual(result["idle_ticks"], 450)
            self.assertEqual(result["memory_used_bytes"], 400 * 1024)

    def test_capture_path_spaces_scientific_notation_and_unknown(self):
        row = monitor.nethogs_row("/a path/java/123/1000\t1.234e+06\t42\n")
        self.assertEqual(row["pid"], 123)
        self.assertEqual(row["tx_reported_bytes"], 1234000)
        self.assertEqual(monitor.nethogs_row("unknown UDP/0/0\t12\t20\n")["pid"], 0)
        for value in ("nan", "inf", "-2"):
            with self.assertRaises(ValueError):
                monitor.nethogs_row("java/1/1\t" + value + "\t0")

    def test_descendant_discovery_and_explicit_pid_reuse(self):
        def process(start, parent=0):
            return {"start_ticks": start, "ppid": parent, "argv": ["test-process"]}
        all_processes = {10: process(1), 11: process(2, 10), 12: process(3, 11)}
        selected = monitor.selected_processes(all_processes, Path("/unused"), {(10, 1): "mirror"})
        self.assertEqual(set(selected), {10, 11, 12})
        all_processes[10]["start_ticks"] = 5
        self.assertEqual(monitor.selected_processes(all_processes, Path("/unused"), {(10, 1): "mirror"}), {})

    def test_project_process_classification(self):
        root = str(monitor.ROOT)
        gateway = Path("/home/test/s3-gateway")
        cases = [(["java", "-jar", root + "/worker/target/worker.jar"], "worker"),
                 (["java", "-jar", "/another/project/worker.jar"], None),
                 (["/usr/bin/consul", "agent", "-dev"], "consul"),
                 (["/usr/bin/consul", "version"], None),
                 (["nginx: master process nginx -p /home/test/s3-gateway/run/"], "nginx"),
                 (["consul-template", "-template=" + root + "/deploy/gateway/nginx.ctmpl:out"], "consul-template")]
        for argv, expected in cases:
            with self.subTest(argv=argv):
                self.assertEqual(monitor.classify(123, {"argv": argv}, gateway), expected)
        deployed = ["nginx: master process nginx -p /home/test/s3-cluster/cluster-b-lab-pc-01/gateway/run/"]
        self.assertEqual(monitor.classify(123, {"argv": deployed}, Path("/home/test/s3-cluster")), "nginx")

    def test_capture_stream_and_shutdown(self):
        script = "import time;print('Refreshing:\\nunknown TCP/0/0\\t10\\t20',flush=True);time.sleep(.05);print('Refreshing:\\nunknown TCP/0/0\\t30\\t50',flush=True)"
        raw = io.StringIO()
        capture = monitor.Capture([sys.executable, "-c", script], raw)
        capture.process.wait(timeout=5)
        capture.close()
        first, last = capture.frames.get_nowait(), capture.frames.get_nowait()
        self.assertTrue(first["complete"])
        self.assertFalse(last["complete"])
        self.assertEqual(first["rows"][0]["rx_reported_bytes"], 20)
        self.assertIsNone(capture.error)

    def test_capture_reports_partial_interface_failure(self):
        raw = io.StringIO()
        capture = monitor.Capture([sys.executable, "-c", "print('Error opening handler for device eth0')"], raw)
        capture.process.wait(timeout=5)
        capture.close()
        self.assertIn("eth0", capture.error)

    def test_live_proc_csv_and_existing_output_protection(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            child_code = "import time\nend=time.monotonic()+10\nwhile time.monotonic()<end: sum(i*i for i in range(5000))\n"
            child = subprocess.Popen([sys.executable, "-c", child_code])
            try:
                command = [sys.executable, str(monitor.ROOT / "scripts/monitor.py"), "--design", "B",
                           "--node-id", "test", "--network", "none", "--interval", "0.1", "--duration", "0.6",
                           "--pid", "fixture=" + str(child.pid), "--output", str(root / "evidence")]
                result = subprocess.run(command, capture_output=True, text=True, timeout=10)
                self.assertEqual(result.returncode, 0, result.stderr)
                out = root / "evidence"
                summary = json.loads((out / "summary.json").read_text())
                self.assertTrue(summary["completed"])
                self.assertFalse(summary["process_network_enabled"])
                with (out / "processes.csv").open() as stream:
                    rows = [r for r in csv.DictReader(stream) if r["component"] == "fixture"]
                self.assertGreaterEqual(len(rows), 2)
                self.assertTrue(any(float(r["cpu_percent_one_core"] or 0) > 0 for r in rows))
                self.assertTrue(all(int(r["rss_bytes"]) > 0 for r in rows))
                before = (out / "host.csv").read_bytes()
                result = subprocess.run(command, capture_output=True, text=True, timeout=10)
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual((out / "host.csv").read_bytes(), before)
            finally:
                child.terminate()
                child.wait(timeout=5)

    def run_capture_fixture(self, temp, fail=False):
        root = Path(temp)
        executable = root / "nethogs"
        script = """#!/usr/bin/env python3
import os, sys, time
if '-h' in sys.argv:
    print('-C : capture TCP and UDP')
elif '-V' in sys.argv:
    print('controlled-test-fixture')
else:
    counter = 0
    while True:
        print('Refreshing:', flush=True)
        print('fixture/%s/%s\\t%s\\t%s' % (os.getpid(), os.getuid(), counter, counter*2), flush=True)
        print('unknown UDP/0/0\\t1\\t2', flush=True)
        counter += 100
        time.sleep(.05)
"""
        if fail:
            script = script.replace("    counter = 0", "    sys.exit(1)\n    counter = 0")
        executable.write_text(script)
        executable.chmod(0o755)
        argv = ["monitor.py", "--design", "B", "--node-id", "fixture", "--duration", ".4",
                "--interval", ".1", "--output", str(root / "evidence")]
        handlers = {sig: monitor.signal.getsignal(sig) for sig in (monitor.signal.SIGINT, monitor.signal.SIGTERM)}
        try:
            with patch.object(sys, "argv", argv), patch.object(monitor.os, "geteuid", return_value=0), \
                    patch.object(monitor.shutil, "which", return_value=str(executable)), redirect_stdout(io.StringIO()):
                monitor.main()
        finally:
            for sig, handler in handlers.items():
                monitor.signal.signal(sig, handler)

    def test_complete_network_csv_with_controlled_capture(self):
        with tempfile.TemporaryDirectory() as temp:
            self.run_capture_fixture(temp)
            out = Path(temp) / "evidence"
            summary = json.loads((out / "summary.json").read_text())
            self.assertTrue(summary["completed"])
            self.assertTrue(summary["process_network_enabled"])
            with (out / "process-network.csv").open() as stream:
                rows = list(csv.DictReader(stream))
            self.assertTrue(any(row["component"] == "unattributed" for row in rows))
            self.assertTrue(any(float(row["rx_reported_bytes_per_s"] or 0) > 0 for row in rows))
            self.assertTrue(any(row["complete"] == "0" for row in rows))

    def test_capture_failure_is_not_a_successful_measurement(self):
        with tempfile.TemporaryDirectory() as temp:
            with self.assertRaises(RuntimeError):
                self.run_capture_fixture(temp, fail=True)
            summary = json.loads((Path(temp) / "evidence/summary.json").read_text())
            self.assertFalse(summary["completed"])
            self.assertIn("NetHogs", summary["error"])


if __name__ == "__main__":
    unittest.main()
