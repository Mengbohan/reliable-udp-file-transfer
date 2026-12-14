"""独立进程测试双机入口；本机复测不能冒充实际Wi-Fi测量。"""
import csv
import json
import os
from pathlib import Path
import re
import socket
import subprocess
import sys
import tempfile
import threading
import unittest
from unittest.mock import patch

from channel import Channel, Link
from lan import diagnose_client, main, read_json, run_client, save_summary, send_json
from raw_udp import send_raw
from sender import send_file
from protocol import ACK


class LanTests(unittest.TestCase):
    def setUp(self):
        self.project = Path(__file__).resolve().parents[1]
        self.temp = tempfile.TemporaryDirectory(prefix="rft-test-lan-", dir=self.project / "tests")
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.options = dict(cwd=self.project, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                            text=True, encoding="utf-8", env=dict(os.environ, PYTHONIOENCODING="utf-8"),
                            creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0)

    def start_server(self, once=True):
        process = subprocess.Popen([sys.executable, "lan.py", "receive", "--bind", "127.0.0.1",
                                    "--port", "0", "--settle", "0.1",
                                    "--out", str(self.root / "receiver")]
                                   + (["--once"] if once else []), **self.options)
        def cleanup():
            if process.poll() is None:
                process.terminate()
            process.communicate(timeout=5)
        self.addCleanup(cleanup)
        # readline交给线程并设置期限，启动异常不能使测试无限卡住。
        lines = []
        reader = threading.Thread(target=lambda: lines.append(process.stdout.readline()), daemon=True)
        reader.start()
        reader.join(8)
        self.assertFalse(reader.is_alive(), "接收端未及时启动")
        match = re.search(r"控制端口：(\d+)", lines[0])
        self.assertIsNotNone(match, lines)
        return process, int(match[1])

    def test_both_modes_two_rounds_in_independent_processes(self):
        server, port = self.start_server()
        source = self.root / "带空格 测试.bin"
        source.write_bytes(bytes(range(256)) * 4 + b"x")
        result = subprocess.run([sys.executable, "lan.py", "send", "--host", "127.0.0.1",
                                 "--port", str(port), "--file", str(source), "--repeats", "2",
                                 "--rto", "0.03", "--retries", "3",
                                 "--out", str(self.root / "sender")], timeout=20, **self.options)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        server_out, server_error = server.communicate(timeout=5)
        self.assertEqual(server.returncode, 0, server_out + server_error)
        with (self.root / "sender/raw.csv").open(encoding="utf-8-sig", newline="") as file:
            rows = list(csv.DictReader(file))
        self.assertEqual([r["mode"] for r in rows], ["raw", "reliable", "reliable", "raw"])
        self.assertTrue(all(r["file_complete"] == "True" and r["success"] == "True" for r in rows))
        for returned in (self.root / "sender").glob("*/received-copy.bin"):
            self.assertEqual(returned.read_bytes(), source.read_bytes())
        server_rows = list((self.root / "receiver").glob("*/case-*/result.json"))
        self.assertEqual(len(server_rows), 4)
        self.assertTrue((self.root / "sender/summary.md").exists())

    def test_tcp_audit_does_not_repair_raw_udp_loss(self):
        server, port = self.start_server()
        def lossy(source, destination, **kwargs):
            proxy = Channel(destination, ("127.0.0.1", 0), forward=Link(loss=0.3), seed=8)
            worker = threading.Thread(target=proxy.run)
            worker.start()
            try:
                result = send_raw(source, proxy.address, **kwargs)
                self.assertTrue(proxy.drain(result["sent_packets"]))
                return result
            finally:
                proxy.stop.set()
                worker.join(3)
        with patch("lan.send_raw", side_effect=lossy):
            folder, rows = run_client("127.0.0.1", port=port, size=8192, repeats=1,
                                      mode="raw", out=self.root / "sender")
        server.communicate(timeout=5)
        self.assertFalse(rows[0]["file_complete"])
        self.assertFalse(rows[0]["bytes_equal"])
        self.assertEqual(rows[0]["retransmissions"], 0)
        self.assertLess(rows[0]["received_bytes"], rows[0]["file_bytes"])
        self.assertTrue(rows[0]["error"])
        original = next((self.root / "receiver").glob("*/case-*/received.bin"))
        self.assertEqual(original.read_bytes(), (folder / "raw-1/received-copy.bin").read_bytes())

    def test_empty_file_in_both_modes(self):
        server, port = self.start_server()
        _, rows = run_client("127.0.0.1", port=port, size=0, repeats=1, rto=0.03,
                             out=self.root / "sender")
        server.communicate(timeout=5)
        self.assertTrue(all(r["file_complete"] for r in rows))
        self.assertIsNone(rows[0]["receiver_active_seconds"])

    def test_final_ack_loss_is_not_hidden_by_tcp_result(self):
        server, port = self.start_server()
        def lossy(source, destination, **kwargs):
            def fault(direction, packet, occurrence):
                if direction == "b" and packet.kind == ACK and packet.block == 9:
                    return {"drop": True}
            proxy = Channel(destination, ("127.0.0.1", 0), fault=fault)
            worker = threading.Thread(target=proxy.run)
            worker.start()
            try:
                result = send_file(source, proxy.address, **kwargs)
                self.assertTrue(proxy.drain(result["sent_packets"]))
                return result
            finally:
                proxy.stop.set()
                worker.join(3)
        with patch("lan.send_file", side_effect=lossy):
            _, rows = run_client("127.0.0.1", port=port, size=8192, repeats=1, mode="reliable",
                                 rto=0.03, retries=2, out=self.root / "sender")
        server.communicate(timeout=5)
        self.assertTrue(rows[0]["file_complete"])
        self.assertFalse(rows[0]["success"])
        self.assertFalse(rows[0]["sender_success"])
        self.assertEqual(rows[0]["retransmissions"], 2)

    def test_receiver_accepts_another_batch_without_restart(self):
        _, port = self.start_server(once=False)
        for batch in (1, 2):
            _, rows = run_client("127.0.0.1", port=port, size=1, repeats=1, mode="raw",
                                 out=self.root / f"sender-{batch}")
            self.assertTrue(rows[0]["file_complete"])
        self.assertEqual(len(list((self.root / "receiver").glob("*/raw.csv"))), 2)

    def test_control_disconnect_releases_udp_receiver(self):
        server, port = self.start_server()
        with socket.create_connection(("127.0.0.1", port), timeout=3) as sock, sock.makefile("rwb") as stream:
            read_json(stream)
            send_json(stream, dict(op="start", mode="raw", size=1024, repeat=1,
                                   rto=0.03, retries=3, interval=0.001, source_md5="0" * 32))
            ready = read_json(stream)
        out, error = server.communicate(timeout=5)
        self.assertEqual(server.returncode, 0, out + error)
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as probe:
            probe.bind(("127.0.0.1", ready["udp_port"]))
        interrupted = next((self.root / "receiver").glob("*/interrupted.json"))
        self.assertTrue(json.loads(interrupted.read_text(encoding="utf-8"))["error"])

    def test_invalid_input_does_not_create_output(self):
        for options in [dict(size=-1), dict(repeats=0), dict(rto=float("nan"))]:
            with self.subTest(options=options), self.assertRaises(ValueError):
                run_client("127.0.0.1", out=self.root / "invalid", **options)
        self.assertFalse((self.root / "invalid").exists())

    def test_udp_probe_diagnose_does_not_create_case_rows(self):
        server, port = self.start_server()
        info = diagnose_client("127.0.0.1", port=port)
        server.communicate(timeout=5)
        self.assertTrue(info["udp_reachable"])
        self.assertEqual(info["status"], "ok")
        self.assertEqual(info["received_probes"], 3)
        self.assertEqual(info["echo_replies"], 3)
        self.assertEqual(list((self.root / "receiver").glob("*/case-*")), [])
        self.assertEqual(list((self.root / "receiver").glob("*/raw.csv")), [])

    def test_udp_probe_blocked_records_diagnostic_in_environment(self):
        server, port = self.start_server()
        real_sendto = socket.socket.sendto

        def drop_probe(sock_self, data, addr):
            if isinstance(data, (bytes, bytearray)) and data.startswith(b"RFT1-PROBE:"):
                return len(data)
            return real_sendto(sock_self, data, addr)

        with patch.object(socket.socket, "sendto", new=drop_probe):
            folder, rows = run_client("127.0.0.1", port=port, size=64, repeats=1,
                                      mode="raw", out=self.root / "sender-blocked")
        server.communicate(timeout=5)
        env = json.loads((folder / "environment.json").read_text(encoding="utf-8"))
        self.assertFalse(env["udp_probe"]["udp_reachable"])
        self.assertEqual(env["udp_probe"]["status"], "no_delivery")
        self.assertEqual(env["udp_probe"]["received_probes"], 0)
        self.assertTrue(rows[0]["file_complete"])

    def test_partial_probe_warns_and_strict_mode_stops_before_transfer(self):
        server, port = self.start_server()
        real_sendto = socket.socket.sendto

        def drop_two(sock, data, addr):
            if data.startswith((b"RFT1-PROBE:1:", b"RFT1-PROBE:2:")):
                return len(data)
            return real_sendto(sock, data, addr)

        folder = self.root / "sender-partial"
        with patch.object(socket.socket, "sendto", new=drop_two):
            with self.assertRaisesRegex(RuntimeError, "严格预检未通过"):
                run_client("127.0.0.1", port=port, out=folder, require_probe=True)
        server.communicate(timeout=5)
        info = json.loads((folder / "environment.json").read_text(encoding="utf-8"))["udp_probe"]
        self.assertEqual((info["received_probes"], info["echo_replies"]), (1, 1))
        self.assertTrue(info["udp_reachable"])
        self.assertEqual(info["status"], "partial")
        self.assertFalse((folder / "raw.csv").exists())
        self.assertEqual(list((self.root / "receiver").glob("*/case-*")), [])

    def test_probe_delivered_but_no_echo(self):
        server, port = self.start_server()
        real_recvfrom = socket.socket.recvfrom

        def discard_echo(sock, size):
            data, peer = real_recvfrom(sock, size)
            if data.startswith(b"RFT1-PONG:"):
                raise socket.timeout()
            return data, peer

        with patch.object(socket.socket, "recvfrom", new=discard_echo):
            info = diagnose_client("127.0.0.1", port=port)
        server.communicate(timeout=5)
        self.assertEqual((info["received_probes"], info["echo_replies"]), (3, 0))
        self.assertEqual(info["status"], "no_echo")
        self.assertFalse(info["udp_reachable"])

    def test_diagnose_exit_codes(self):
        for status, code in [("ok", 0), ("partial", 3), ("no_echo", 1), ("no_delivery", 1)]:
            with self.subTest(status=status), patch.object(sys, "argv", ["lan.py", "diagnose", "--host", "127.0.0.1"]):
                with patch("lan.diagnose_client", return_value={"status": status}):
                    self.assertEqual(main(), code)

    def test_lan_save_summary_separates_success_and_failure_and_draws_svg(self):
        out_dir = self.root / "lan-sum"
        out_dir.mkdir()
        rows = [
            dict(scenario="Wi-Fi", mode="reliable", repeat=1, file_bytes=1024,
                 file_complete=True, success=True, sender_elapsed_seconds=0.5,
                 receiver_active_seconds=0.4, retransmissions=0, retransmitted_bytes=0,
                 ack_wait_seconds=0.2, rtt_samples=2, rtt_mean_seconds=0.01, error=""),
            dict(scenario="Wi-Fi", mode="reliable", repeat=2, file_bytes=1024,
                 file_complete=True, success=False, sender_elapsed_seconds=5.0,
                 receiver_active_seconds=0.4, retransmissions=10, retransmitted_bytes=5000,
                 ack_wait_seconds=4.9, rtt_samples=1, rtt_mean_seconds=0.01, error="最终ACK超时"),
        ]
        save_summary(out_dir, rows)
        with (out_dir / "summary.csv").open(encoding="utf-8-sig", newline="") as file:
            summary_rows = list(csv.DictReader(file))
        self.assertEqual(float(summary_rows[0]["success_seconds_mean"]), 0.5)
        self.assertEqual(float(summary_rows[0]["failure_seconds_mean"]), 5.0)
        with (out_dir / "failures.csv").open(encoding="utf-8-sig", newline="") as file:
            failures = list(csv.DictReader(file))
        self.assertEqual(len(failures), 1)
        for name in ("completeness.svg", "duration.svg", "retries.svg"):
            self.assertTrue((out_dir / name).exists())
