"""运行：python -m unittest discover -s tests -v"""
import hashlib
import json
from pathlib import Path
import socket
import tempfile
import unittest
from unittest.mock import patch

from channel import Link
from experiment import make_file, run_case
from protocol import ACK, DATA, FIN, START, HEADER, Packet, checksum
from sender import send_file


class ProtocolTests(unittest.TestCase):
    def test_checksum_known_vector(self):
        self.assertEqual(checksum(bytes.fromhex("0001f203f4f5f6f7")), 0x220d)

    def test_packet_roundtrip_even_and_odd(self):
        self.assertEqual(HEADER.size, 24)
        for payload in [b"", b"a", b"ab", bytes(range(256))]:
            packet = Packet(DATA, 123456, 7, payload)
            self.assertEqual(Packet.decode(packet.encode()), packet)
            self.assertEqual(checksum(packet.encode()), 0)

    def test_every_single_bit_corruption_is_detected(self):
        wire = Packet(DATA, 7, 2, b"hello world").encode()
        for bit in range(len(wire) * 8):
            damaged = bytearray(wire)
            damaged[bit // 8] ^= 1 << (bit % 8)
            with self.assertRaises(ValueError):
                Packet.decode(bytes(damaged))

    def test_truncated_and_oversized(self):
        wire = Packet(DATA, 7, 1, b"ab").encode()
        for invalid in [b"", wire[:-1], wire + b"x"]:
            with self.assertRaises(ValueError):
                Packet.decode(invalid)
        with self.assertRaises(ValueError):
            Packet(DATA, 1, 1, bytes(1201)).encode()


class TransferTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="rft-test-", dir=Path(__file__).resolve().parent)
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.counter = 0

    def run_transfer(self, size=8192, **kwargs):
        self.counter += 1
        source = self.root / f"source-{self.counter}"
        make_file(source, size)
        folder = self.root / f"case-{self.counter}"
        return run_case(source, folder, rto=0.03, retries=20, **kwargs), folder

    def assert_complete(self, result):
        self.assertTrue(result["success"], result)
        self.assertTrue(result["bytes_equal"])
        self.assertEqual(result["source_md5"], result["received_md5"])
        self.assertEqual(result["receiver_written_blocks"], (result["file_bytes"] + 1023) // 1024)

    def test_boundary_sizes_and_one_mib(self):
        for size in [0, 1, 1024, 1025, 1048576]:
            with self.subTest(size=size):
                result, _ = self.run_transfer(size)
                self.assert_complete(result)
                self.assertEqual(result["retransmissions"], 0)

    def test_data_and_ack_loss(self):
        result, _ = self.run_transfer(forward=Link(loss=0.3), backward=Link(loss=0.3), seed=8)
        self.assert_complete(result)
        self.assertGreater(result["retransmissions"], 0)
        self.assertGreater(result["f_dropped"], 0)
        self.assertGreater(result["b_dropped"], 0)

    def test_data_and_ack_corruption(self):
        result, _ = self.run_transfer(forward=Link(corrupt=0.3), backward=Link(corrupt=0.3), seed=8)
        self.assert_complete(result)
        self.assertGreater(result["receiver_invalid"], 0)
        self.assertGreater(result["invalid_acks"], 0)

    def test_lost_start_and_final_ack(self):
        def fault(direction, packet, occurrence):
            if direction == "b" and packet.kind == ACK and packet.block in [0, 9] and occurrence == 1:
                return {"drop": True}
        result, _ = self.run_transfer(fault=fault)
        self.assert_complete(result)
        self.assertEqual(result["retransmissions"], 2)
        self.assertEqual(result["receiver_duplicates"], 2)

    def test_all_final_acks_lost_preserves_file_completeness(self):
        def fault(direction, packet, occurrence):
            if direction == "b" and packet.kind == ACK and packet.block == 9:
                return {"drop": True}
        result, _ = self.run_transfer(fault=fault)
        self.assertFalse(result["success"])
        self.assertFalse(result["sender_success"])
        self.assertTrue(result["bytes_equal"])
        self.assertTrue(result["file_complete"])
        self.assertEqual(result["retransmissions"], 20)
        self.assertTrue(result["error"])

    def test_delayed_old_data_and_ack_after_sequence_wrap(self):
        def fault(direction, packet, occurrence):
            if packet.block == 1 and occurrence == 1:
                return {"delay": 0.10}
            # 让第 3 块在途中等待，使第 1 块旧副本/旧 ACK 在 seq 再次为 1 时到达。
            if packet.block == 3 and occurrence <= 3:
                return {"delay": 0.15}
        result, folder = self.run_transfer(fault=fault)
        self.assert_complete(result)
        self.assertGreater(result["receiver_duplicates"], 0)
        self.assertGreater(result["stale_acks"], 0)
        events = [json.loads(line) for line in (folder / "receiver.jsonl").read_text(encoding="utf-8").splitlines()]
        written = [event["block"] for event in events if event["event"] == "write"]
        self.assertEqual(written, list(range(1, 9)))

    def test_combined_faults(self):
        result, _ = self.run_transfer(size=16384, forward=Link(0.1, 0.1, 0, 0.2, 0.08),
                                      backward=Link(0.1, 0.1, 0, 0.2, 0.08), seed=42)
        self.assert_complete(result)

    def test_retry_limit_reports_failure(self):
        source = self.root / "failed-source"
        make_file(source, 1024)
        result = run_case(source, self.root / "failed", forward=Link(loss=1), rto=0.01, retries=2)
        self.assertFalse(result["success"])
        self.assertFalse(result["sender_success"])
        self.assertEqual(result["retransmissions"], 2)
        self.assertEqual(result["sent_packets"], 3)
        self.assertFalse((self.root / "failed" / "received.bin").exists())

    def test_bad_fin_md5_does_not_publish_file(self):
        # 直接投递“校验和合法，但文件 MD5 不匹配”的 FIN，验证最终完整性闸门。
        from receiver import Receiver
        receiver = Receiver(self.root / "bad.bin", ("127.0.0.1", 0))
        self.addCleanup(receiver.sock.close)
        self.addCleanup(receiver.events.close)
        peer_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        peer_socket.bind(("127.0.0.1", 0))
        self.addCleanup(peer_socket.close)
        peer = peer_socket.getsockname()
        receiver.process(Packet(START, 5, 0, json.dumps(dict(size=1, block_size=1024, rto=0.1, retries=2)).encode()).encode(), peer)
        self.addCleanup(receiver.file.close)
        receiver.process(Packet(DATA, 5, 1, b"a").encode(), peer)
        receiver.process(Packet(FIN, 5, 2, hashlib.md5(b"b").hexdigest().encode()).encode(), peer)
        self.assertFalse(receiver.stats["success"])
        self.assertFalse(receiver.output.exists())

    def test_raw_baseline_and_failure_under_loss(self):
        for size in [0, 65536]:
            result, _ = self.run_transfer(size, mode="raw")
            self.assertTrue(result["success"], result)
        result, folder = self.run_transfer(65536, mode="raw", forward=Link(loss=0.3), seed=8)
        self.assertFalse(result["success"])
        self.assertFalse(result["file_complete"])
        self.assertTrue(result["error"])
        self.assertEqual(result["retransmissions"], 0)
        self.assertLess(result["received_bytes"], result["file_bytes"])
        sent = [json.loads(line) for line in (folder / "sender.jsonl").read_text(encoding="utf-8").splitlines()]
        received = [json.loads(line) for line in (folder / "receiver.jsonl").read_text(encoding="utf-8").splitlines()]
        self.assertEqual(sum(e["event"] == "send" for e in sent), result["sent_packets"])
        self.assertEqual(sum(e["event"] == "receive" for e in received), result["f_forwarded"])

    def test_rtt_sampling_karn_rule_and_adaptive_rto(self):
        # 丢包场景验证 Karn 规则：仅首传成功块采样 RTT
        result, folder = self.run_transfer(
            size=4096, forward=Link(loss=0.25), backward=Link(loss=0.2), seed=8,
            adaptive_rto=True, min_rto=0.02, max_rto=0.5,
        )
        self.assert_complete(result)
        sender_events = [json.loads(line) for line in (folder / "sender.jsonl").read_text(encoding="utf-8").splitlines()]
        ack_events = [e for e in sender_events if e["event"] == "ack"]
        first_try_acks = [e for e in ack_events if e["attempt"] == 0]
        retry_acks = [e for e in ack_events if e["attempt"] > 0]
        self.assertEqual(result["rtt_samples"], len(first_try_acks))
        self.assertTrue(all(e["rtt"] is not None for e in first_try_acks))
        self.assertTrue(all(e["rtt"] is None for e in retry_acks))
        self.assertGreater(result["rtt_mean_seconds"], 0.0)

        # 固定双向延迟 50ms 下，初始小 RTO (0.04s) 应自适应抬升到 > 0.1s 并稳定完成
        source = self.root / "adaptive-delay.bin"
        make_file(source, 4096)
        delayed = run_case(
            source, self.root / "adaptive-delay",
            forward=Link(delay=0.05), backward=Link(delay=0.05),
            rto=0.04, retries=15, adaptive_rto=True, min_rto=0.02, max_rto=1.0,
        )
        self.assert_complete(delayed)
        self.assertGreater(delayed["final_rto_seconds"], 0.10)
        self.assertGreater(delayed["rtt_mean_seconds"], 0.08)

    def test_windows_connection_reset_does_not_abort_transfer(self):
        from receiver import Receiver
        source = self.root / "icmp-source.bin"
        make_file(source, 2048)
        output = self.root / "icmp-out.bin"
        receiver = Receiver(output, ("127.0.0.1", 0), log=self.root / "icmp-recv.jsonl")
        import threading
        worker = threading.Thread(target=receiver.run)
        worker.start()
        real_socket_cls = socket.socket
        calls = {"count": 0}

        class ResetOnceSocket:
            def __init__(self, *args, **kwargs):
                self._inner = real_socket_cls(*args, **kwargs)

            def recv(self, bufsize):
                calls["count"] += 1
                if calls["count"] <= 2:
                    raise ConnectionResetError("模拟 WinError 10054")
                return self._inner.recv(bufsize)

            def __getattr__(self, name):
                return getattr(self._inner, name)

        try:
            with patch("sender.socket.socket", side_effect=lambda *a, **kw: ResetOnceSocket(*a, **kw)):
                stats = send_file(source, receiver.address, rto=0.04, retries=8,
                                  log=self.root / "icmp-send.jsonl")
        finally:
            receiver.stop.set()
            worker.join(3)
        self.assertTrue(stats["success"], stats)
        self.assertEqual(stats["icmp_unreachable"], 2)
        self.assertEqual(source.read_bytes(), output.read_bytes())
        send_events = [json.loads(line) for line in (self.root / "icmp-send.jsonl").read_text(encoding="utf-8").splitlines()]
        self.assertEqual(sum(e["event"] == "icmp_unreachable" for e in send_events), 2)

    def test_event_logs_record_invalid_stale_reject_and_actual_delay(self):
        def fault(direction, packet, occurrence):
            if direction == "b" and packet.kind == ACK and packet.block == 1 and occurrence == 1:
                return {"corrupt": True}
            if direction == "f" and packet.kind == DATA and packet.block == 2 and occurrence == 1:
                return {"delay": 0.08}
        result, folder = self.run_transfer(size=2048, fault=fault)
        self.assert_complete(result)
        send_events = [json.loads(line) for line in (folder / "sender.jsonl").read_text(encoding="utf-8").splitlines()]
        chan_events = [json.loads(line) for line in (folder / "channel.jsonl").read_text(encoding="utf-8").splitlines()]
        self.assertTrue(any(e["event"] == "invalid_ack" for e in send_events))
        fwd = [e for e in chan_events if e["event"] == "forward"]
        self.assertTrue(all("target_delay" in e and "actual_delay" in e for e in fwd))

        # 直接向接收端投递未建会话的 DATA，验证 reject 事件记录
        from receiver import Receiver
        recv = Receiver(self.root / "rej.bin", ("127.0.0.1", 0), log=self.root / "rej.jsonl")
        try:
            recv.process(Packet(DATA, 99, 1, b"abc").encode(), ("127.0.0.1", 12345))
        finally:
            recv.events.close()
            recv.sock.close()
        rej_events = [json.loads(line) for line in (self.root / "rej.jsonl").read_text(encoding="utf-8").splitlines()]
        self.assertTrue(any(e["event"] == "reject" and e["reason"] == "before_start" for e in rej_events))


if __name__ == "__main__":
    unittest.main()
