"""RFC 1350 TFTP 可选扩展模块测试。"""
from pathlib import Path
import socket
import tempfile
import threading
import unittest

from channel import Channel, Link
from tftp import (
    ACK, DATA, ERROR, RRQ, WRQ, TftpError, TftpPacket, TftpServer,
    _iter_tftp_blocks, tftp_get, tftp_put,
)


class TftpTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="rft-test-tftp-", dir=Path(__file__).parent)
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.srv_dir = self.root / "server"
        self.srv_dir.mkdir()

    def start_server(self, **kwargs):
        server = TftpServer(self.srv_dir, ("127.0.0.1", 0), rto=0.05, retries=12, **kwargs)
        thread = threading.Thread(target=server.run, daemon=True)
        thread.start()

        def cleanup():
            server.stop.set()
            thread.join(3)

        self.addCleanup(cleanup)
        return server

    def test_packet_roundtrip_and_errors(self):
        for pkt in [
            TftpPacket(opcode=RRQ, filename="a.bin", mode="octet"),
            TftpPacket(opcode=WRQ, filename="中文.txt", mode="octet"),
            TftpPacket(opcode=DATA, block=1, data=b"hello"),
            TftpPacket(opcode=DATA, block=2, data=b""),
            TftpPacket(opcode=ACK, block=0),
            TftpPacket(opcode=ERROR, error_code=1, error_msg="File not found"),
        ]:
            self.assertEqual(TftpPacket.decode(pkt.encode()), pkt)

    def test_boundary_sizes_including_exact_512_zero_tail(self):
        server = self.start_server()
        for size in (0, 511, 512, 513, 2048):
            with self.subTest(size=size):
                src = self.root / f"src-{size}.bin"
                data = bytes((i * 31) % 256 for i in range(size))
                src.write_bytes(data)
                blocks = list(_iter_tftp_blocks(src))
                if size % 512 == 0:
                    self.assertEqual(blocks[-1][1], b"")
                put_res = tftp_put(src, f"file-{size}.bin", server.address, rto=0.05, retries=8)
                self.assertTrue(put_res["success"])
                self.assertEqual((self.srv_dir / f"file-{size}.bin").read_bytes(), data)
                dst = self.root / f"got-{size}.bin"
                get_res = tftp_get(f"file-{size}.bin", dst, server.address, rto=0.05, retries=8)
                self.assertTrue(get_res["success"])
                self.assertEqual(dst.read_bytes(), data)

    def test_transfer_over_lossy_channel(self):
        server = self.start_server(fixed_tid=True)
        proxy = Channel(server.address, ("127.0.0.1", 0),
                        forward=Link(loss=0.25), backward=Link(loss=0.20), seed=12)
        worker = threading.Thread(target=proxy.run, daemon=True)
        worker.start()
        self.addCleanup(lambda: (proxy.stop.set(), worker.join(3)))
        src = self.root / "lossy.bin"
        payload = bytes((i * 17) % 256 for i in range(4096))
        src.write_bytes(payload)
        res = tftp_put(src, "lossy.bin", proxy.address, rto=0.04, retries=15)
        self.assertTrue(res["success"])
        self.assertGreater(res["retransmissions"], 0)
        self.assertEqual((self.srv_dir / "lossy.bin").read_bytes(), payload)

    def test_error_codes_and_unknown_tid(self):
        server = self.start_server()
        with self.assertRaises(TftpError) as ctx1:
            tftp_get("missing.bin", self.root / "missing.bin", server.address, rto=0.05, retries=2)
        self.assertEqual(ctx1.exception.code, 1)

        existing = self.srv_dir / "exists.bin"
        existing.write_bytes(b"old")
        src = self.root / "new.bin"
        src.write_bytes(b"new")
        with self.assertRaises(TftpError) as ctx6:
            tftp_put(src, "exists.bin", server.address, rto=0.05, retries=2)
        self.assertEqual(ctx6.exception.code, 6)

        # 非法 opcode 返回 ERROR(4)
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            sock.settimeout(1.0)
            sock.sendto(b"\x00\x09bad", server.address)
            reply, _ = sock.recvfrom(1024)
            pkt = TftpPacket.decode(reply)
            self.assertEqual((pkt.opcode, pkt.error_code), (ERROR, 4))

        # 客户端在等待 ACK(1) 时收到陌生 TID 的干扰包，应回复 ERROR(5) 并继续完成原传输
        src2 = self.root / "tid.bin"
        src2.write_bytes(b"hello-tid")
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as client, \
                socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as intruder:
            client.bind(("127.0.0.1", 0))
            client.settimeout(1.0)
            intruder.settimeout(1.0)
            client.sendto(TftpPacket(opcode=WRQ, filename="tid.bin", mode="octet").encode(), server.address)
            ack0, server_tid = client.recvfrom(1024)
            self.assertEqual(TftpPacket.decode(ack0), TftpPacket(opcode=ACK, block=0))
            # 干扰者向服务端新 TID 发包，应收到 ERROR(5)
            intruder.sendto(TftpPacket(opcode=DATA, block=1, data=b"bad").encode(), server_tid)
            err_wire, _ = intruder.recvfrom(1024)
            err_pkt = TftpPacket.decode(err_wire)
            self.assertEqual((err_pkt.opcode, err_pkt.error_code), (ERROR, 5))
            # 原客户端继续正常发送 DATA(1)，应收到 ACK(1) 且文件内容正确
            client.sendto(TftpPacket(opcode=DATA, block=1, data=b"hello-tid").encode(), server_tid)
            ack1, _ = client.recvfrom(1024)
            self.assertEqual(TftpPacket.decode(ack1), TftpPacket(opcode=ACK, block=1))
        # 等待服务端写入完成发布
        import time
        deadline = time.perf_counter() + 1.0
        while not (self.srv_dir / "tid.bin").exists() and time.perf_counter() < deadline:
            time.sleep(0.02)
        self.assertEqual((self.srv_dir / "tid.bin").read_bytes(), b"hello-tid")
