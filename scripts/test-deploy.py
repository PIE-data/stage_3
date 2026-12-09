#!/usr/bin/env python3
"""Exercise local and lab deployment configuration without starting services."""

import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import patch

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

    def test_cluster_addresses_and_roles(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "hosts.json"
            path.write_text(json.dumps({"lab-pc-01": "192.168.10.11", "lab-pc-02": "192.168.10.12", "lab-pc-03": "192.168.10.13", "lab-pc-04": "192.168.10.14"}))
            hosts = deploy.addresses("cluster", path)
            for design in ("A", "B"):
                for node in hosts:
                    content = deploy.worker_config("cluster", design, node, hosts, Path(temp))
                    self.assertIn("HTTP_BASE_PORT=7101", content)
                    self.assertIn("JAVA_HEAP_MAX=2g", content)
                    self.assertIn("HZ_MEMBERS=192.168.10.11,192.168.10.12,192.168.10.13,192.168.10.14", content)
                    self.assertIn("SERVER_BIND=0.0.0.0", content)
                    self.assertIn("WAIT_FOR_READY=0", content)
                    self.assertIn("WORKER_ROLES_LIST=(crawl,index,search)", content)
                    self.assertIn("CONSUL_AGENT_URL=http://127.0.0.1:8500", content)

    def test_reject_invalid_hosts(self):
        for hosts in (None, {}, [], {"lab 1": "192.168.1.2"}, {"lab1": "127.0.0.1"},
                      {"lab1": "192.168.1.2", "lab2": "192.168.1.2"},
                      {"lab1": "8.8.8.8"}, {"lab1": 1}):
            with self.subTest(hosts=hosts), tempfile.TemporaryDirectory() as temp:
                path = Path(temp) / "hosts.json"
                if hosts is not None:
                    path.write_text(json.dumps(hosts))
                with self.assertRaises(ValueError):
                    deploy.addresses("cluster", path if hosts is not None else None)

    def test_consul_roles_for_one_two_three_and_four_machines(self):
        for count in (1, 2, 3, 4):
            with self.subTest(count=count):
                hosts = {f"lab-pc-{i}": f"10.10.10.{i}" for i in range(1, count + 1)}
                for index, node in enumerate(hosts):
                    command = deploy.consul_command("cluster", node, hosts, Path("/tmp/consul"), "consul")
                    is_server = index < (3 if count >= 3 else 1)
                    self.assertEqual("-server" in command, is_server)
                    self.assertEqual(f"-bootstrap-expect={3 if count >= 3 else 1}" in command, is_server)
                    self.assertEqual("-retry-join=10.10.10.1" in command, index > 0)
                    self.assertIn("-client=0.0.0.0", command)

    def test_explicit_heap_is_shared_by_designs(self):
        for design in ("A", "B"):
            hosts = {"lab-pc-01": "10.20.30.11"}
            self.assertIn("JAVA_HEAP_MAX=3g", deploy.worker_config("cluster", design, "lab-pc-01",
                                                             hosts, Path("/tmp/test"), "3g"))
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "hosts.json"
            path.write_text('{"lab-pc-01":"10.20.30.11"}')
            args = SimpleNamespace(action="plan", mode="cluster", design="B", node="lab-pc-01",
                                   gateway_node=None, hosts=path, heap="invalid")
            with self.assertRaisesRegex(ValueError, "--heap"):
                deploy.run(args)

    def test_gateway_node_validation_and_ordered_default(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "hosts.json"
            path.write_text('{"lab-pc-03":"10.0.0.3","lab-pc-01":"10.0.0.1"}')
            args = SimpleNamespace(action="plan", mode="cluster", design="B", node="absent",
                                   gateway_node=None, hosts=path)
            with self.assertRaisesRegex(ValueError, "--node"):
                deploy.run(args)
            args.node = "lab-pc-03"
            args.gateway_node = "absent"
            with self.assertRaisesRegex(ValueError, "--gateway-node"):
                deploy.run(args)
            args.gateway_node = "lab-pc-01"
            with patch.object(deploy, "start_gateway") as gateway, \
                 patch.object(deploy, "wait_consul_leader") as leader, \
                 patch.object(deploy, "require_free_ports") as ports:
                args.action = "gateway-start"
                with self.assertRaisesRegex(ValueError, "gateway-start must run"):
                    deploy.run(args)
                gateway.assert_not_called()
                leader.assert_not_called()
                ports.assert_not_called()

    def test_gateway_requires_local_agent_before_start(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "hosts.json"
            path.write_text('{"lab-pc-01":"10.0.0.1"}')
            args = SimpleNamespace(action="gateway-start", mode="cluster", design="A",
                                   node="lab-pc-01", gateway_node=None, hosts=path)
            with patch.object(Path, "exists", return_value=False):
                with self.assertRaisesRegex(RuntimeError, "Start this node's Consul agent"):
                    deploy.run(args)

    def test_gateway_waits_for_leader_and_only_claims_port_8080(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "hosts.json"
            path.write_text('{"lab-pc-01":"10.0.0.1"}')
            args = SimpleNamespace(action="gateway-start", mode="cluster", design="A",
                                   node="lab-pc-01", gateway_node=None, hosts=path)
            with patch.object(Path, "exists", autospec=True, side_effect=lambda self: self.name == "consul.pid.json"), \
                 patch.object(Path, "read_text", autospec=True, side_effect=lambda self: path.read_bytes().decode() if self == path else '{"pid":1,"start_ticks":1}'), \
                 patch.object(deploy, "owned_process", return_value=True), \
                 patch.object(deploy, "wait_consul_leader") as leader, \
                 patch.object(deploy, "require_free_ports") as ports, \
                 patch.object(deploy, "start_gateway") as gateway:
                deploy.run(args)
                leader.assert_called_once()
                ports.assert_called_once_with([8080])
                gateway.assert_called_once()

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
