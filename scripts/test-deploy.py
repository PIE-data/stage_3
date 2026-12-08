#!/usr/bin/env python3
"""Exercise local and two-machine deployment configuration without starting services."""

import json
from pathlib import Path
import subprocess
import tempfile
import unittest

import deploy


class DeploymentTest(unittest.TestCase):
    def test_local_has_three_workers_and_loopback(self):
        for design in ("A", "B"):
            with self.subTest(design=design):
                hosts = deploy.addresses("local", None)
                result = deploy.worker_config("local", design, "andrea", hosts, Path("/tmp/test"))
                self.assertIn("WAIT_FOR_READY=1", result)
                self.assertIn("HZ_MEMBERS=127.0.0.1", result)
                self.assertIn("crawl,index index,search crawl,search", result)

    def test_two_machine_addresses_and_roles(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "hosts.json"
            path.write_text(json.dumps({"andrea": "192.168.10.11", "ivan": "192.168.10.12"}))
            hosts = deploy.addresses("two-machine", path)
            for design in ("A", "B"):
                first = deploy.worker_config("two-machine", design, "andrea", hosts, Path(temp))
                second = deploy.worker_config("two-machine", design, "ivan", hosts, Path(temp))
                self.assertIn("HTTP_BASE_PORT=7101", first)
                self.assertIn("HTTP_BASE_PORT=7201", second)
                for content in (first, second):
                    self.assertIn("HZ_MEMBERS=192.168.10.11,192.168.10.12", content)
                    self.assertIn("SERVER_BIND=0.0.0.0", content)
                    self.assertIn("WAIT_FOR_READY=0", content)
                    self.assertIn("WORKER_ROLES_LIST=(crawl,index,search)", content)
                    self.assertIn("CONSUL_AGENT_URL=http://127.0.0.1:8500", content)

    def test_reject_invalid_hosts(self):
        for hosts in (None, {"andrea": "127.0.0.1", "ivan": "192.168.1.2"},
                      {"andrea": "192.168.1.2", "ivan": "192.168.1.2"},
                      {"andrea": "192.168.1.2"}, {"andrea": "8.8.8.8", "ivan": "192.168.1.2"}):
            with self.subTest(hosts=hosts), tempfile.TemporaryDirectory() as temp:
                path = Path(temp) / "hosts.json"
                if hosts is not None:
                    path.write_text(json.dumps(hosts))
                with self.assertRaises(ValueError):
                    deploy.addresses("two-machine", path if hosts is not None else None)

    def test_planned_config_can_be_sourced_by_existing_worker_script(self):
        with tempfile.TemporaryDirectory(prefix="stage 3 ") as temp:
            config = Path(temp) / "worker.env"
            config.write_text(deploy.worker_config("local", "B", "andrea", deploy.addresses("local", None), Path(temp)))
            result = subprocess.run(["bash", "-c", 'source "$1"; printf "%s|%s|%s" "$RUN_DIR" "$DESIGN" "${WORKER_ROLES_LIST[2]}"',
                                     "bash", str(config)], capture_output=True, text=True, check=True)
            self.assertEqual(result.stdout, str(Path(temp) / "workers") + "|B|crawl,search")

    def test_refuse_port_in_use_before_starting_any_process(self):
        import socket
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            listener.listen()
            with self.assertRaisesRegex(RuntimeError, "already in use"):
                deploy.require_free_ports([listener.getsockname()[1]])


if __name__ == "__main__":
    unittest.main()
