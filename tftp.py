"""可选扩展：RFC 1350 TFTP 标准 512 字节分块、0 字节尾块与错误码实现（仅作协议对比扩展）。"""
import argparse
from dataclasses import dataclass
import os
from pathlib import Path
import socket
import struct
import threading
import time

from protocol import address

RRQ, WRQ, DATA, ACK, ERROR = 1, 2, 3, 4, 5
BLOCK_SIZE = 512

ERROR_MESSAGES = {
    0: "Not defined",
    1: "File not found",
    2: "Access violation",
    3: "Disk full or allocation exceeded",
    4: "Illegal TFTP operation",
    5: "Unknown transfer ID",
    6: "File already exists",
    7: "No such user",
}


class TftpError(RuntimeError):
    def __init__(self, code: int, message: str):
        super().__init__(f"TFTP ERROR {code}: {message}")
        self.code = code
        self.message = message


@dataclass(frozen=True)
class TftpPacket:
    opcode: int
    filename: str = ""
    mode: str = "octet"
    block: int = 0
    data: bytes = b""
    error_code: int = 0
    error_msg: str = ""

    def encode(self) -> bytes:
        if self.opcode in (RRQ, WRQ):
            return (struct.pack("!H", self.opcode)
                    + self.filename.encode("utf-8") + b"\0"
                    + self.mode.encode("ascii") + b"\0")
        if self.opcode == DATA:
            if not 0 <= self.block <= 0xffff or len(self.data) > BLOCK_SIZE:
                raise ValueError("TFTP DATA 块号或负载超出范围")
            return struct.pack("!HH", DATA, self.block) + self.data
        if self.opcode == ACK:
            if not 0 <= self.block <= 0xffff:
                raise ValueError("TFTP ACK 块号超出范围")
            return struct.pack("!HH", ACK, self.block)
        if self.opcode == ERROR:
            msg = self.error_msg or ERROR_MESSAGES.get(self.error_code, "Error")
            return struct.pack("!HH", ERROR, self.error_code) + msg.encode("utf-8") + b"\0"
        raise ValueError(f"不支持的 TFTP opcode: {self.opcode}")

    @classmethod
    def decode(cls, wire: bytes) -> "TftpPacket":
        if len(wire) < 2:
            raise ValueError("TFTP 短报文")
        (opcode,) = struct.unpack_from("!H", wire, 0)
        if opcode in (RRQ, WRQ):
            parts = wire[2:].split(b"\0")
            if len(parts) < 3 or not parts[0] or not parts[1]:
                raise ValueError("TFTP RRQ/WRQ 格式错误")
            filename = parts[0].decode("utf-8")
            mode = parts[1].decode("ascii").lower()
            if mode not in ("octet", "netascii"):
                raise ValueError(f"不支持的传输模式: {mode}")
            return cls(opcode=opcode, filename=filename, mode=mode)
        if opcode == DATA:
            if len(wire) < 4 or len(wire) > 4 + BLOCK_SIZE:
                raise ValueError("TFTP DATA 长度非法")
            _, block = struct.unpack_from("!HH", wire, 0)
            return cls(opcode=DATA, block=block, data=wire[4:])
        if opcode == ACK:
            if len(wire) != 4:
                raise ValueError("TFTP ACK 长度非法")
            _, block = struct.unpack_from("!HH", wire, 0)
            return cls(opcode=ACK, block=block)
        if opcode == ERROR:
            if len(wire) < 5:
                raise ValueError("TFTP ERROR 长度非法")
            _, code = struct.unpack_from("!HH", wire, 0)
            msg = wire[4:].split(b"\0", 1)[0].decode("utf-8", errors="replace")
            return cls(opcode=ERROR, error_code=code, error_msg=msg)
        raise ValueError(f"非法 TFTP opcode: {opcode}")


def _send_error(sock, peer, code, msg=None):
    wire = TftpPacket(opcode=ERROR, error_code=code, error_msg=msg or ERROR_MESSAGES.get(code, "")).encode()
    sock.sendto(wire, peer)


def _safe_target(root_dir: Path, filename: str) -> Path:
    if not filename or "/" in filename or "\\" in filename or ".." in filename:
        raise PermissionError("仅允许访问根目录下的单文件名")
    target = (root_dir / filename).resolve()
    if target.parent != root_dir.resolve():
        raise PermissionError("路径越界")
    return target


def _exchange_data_block(sock, peer_filter, wire, expect_block, rto, retries):
    """发送 DATA 并等待匹配的 ACK；收到陌生 TID 时返回 ERROR(5) 且不中断会话。"""
    retransmissions = 0
    for attempt in range(retries + 1):
        sock.sendto(wire, peer_filter)
        if attempt:
            retransmissions += 1
        deadline = time.perf_counter() + rto
        while time.perf_counter() < deadline:
            sock.settimeout(max(0.005, deadline - time.perf_counter()))
            try:
                incoming, source = sock.recvfrom(2048)
            except socket.timeout:
                break
            if source != peer_filter:
                _send_error(sock, source, 5)
                continue
            try:
                pkt = TftpPacket.decode(incoming)
            except ValueError:
                continue
            if pkt.opcode == ERROR:
                raise TftpError(pkt.error_code, pkt.error_msg)
            if pkt.opcode == ACK and pkt.block == expect_block:
                return retransmissions
    raise TimeoutError(f"TFTP 块 {expect_block} 重传 {retries} 次后超时")


def _iter_tftp_blocks(path: Path):
    """按 512 字节切分；文件恰好为 512 整数倍（含 0 字节）时末尾补发 0 字节块。"""
    block = 1
    sent_short = False
    with path.open("rb") as file:
        while True:
            chunk = file.read(BLOCK_SIZE)
            if block > 0xffff:
                raise ValueError("文件超过 RFC 1350 16 位块号上限")
            yield block, chunk
            if len(chunk) < BLOCK_SIZE:
                sent_short = True
                break
            block += 1
    if not sent_short:
        yield block, b""


class TftpServer:
    def __init__(self, root_dir, bind=("127.0.0.1", 0), *, rto=0.3, retries=10, fixed_tid=False):
        self.root_dir = Path(root_dir)
        self.root_dir.mkdir(parents=True, exist_ok=True)
        self.rto = rto
        self.retries = retries
        self.fixed_tid = fixed_tid
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.bind(bind)
        self.sock.settimeout(0.05)
        self.address = self.sock.getsockname()
        self.stop = threading.Event()
        self.threads = []

    def _open_session_socket(self):
        if self.fixed_tid:
            return self.sock, False
        sess = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sess.bind((self.address[0], 0))
        return sess, True

    def _handle_wrq(self, target: Path, client_peer):
        sock, own_sock = self._open_session_socket()
        partial = Path(str(target) + ".part")
        expected = 1
        file = None
        completed = False
        try:
            if target.exists() or partial.exists():
                _send_error(sock, client_peer, 6)
                return
            ack0 = TftpPacket(opcode=ACK, block=0).encode()
            sock.sendto(ack0, client_peer)
            file = partial.open("wb")
            linger_until = None
            last_activity = time.perf_counter()
            while not self.stop.is_set():
                now = time.perf_counter()
                if completed and now >= linger_until:
                    break
                if not completed and now - last_activity > max(2.0, self.rto * (self.retries + 2)):
                    break
                sock.settimeout(0.05)
                try:
                    incoming, source = sock.recvfrom(2048)
                except socket.timeout:
                    continue
                if source != client_peer:
                    _send_error(sock, source, 5)
                    continue
                last_activity = time.perf_counter()
                try:
                    pkt = TftpPacket.decode(incoming)
                except ValueError:
                    _send_error(sock, client_peer, 4)
                    continue
                if pkt.opcode != DATA:
                    _send_error(sock, client_peer, 4)
                    continue
                if pkt.block < expected:
                    sock.sendto(TftpPacket(opcode=ACK, block=pkt.block).encode(), client_peer)
                elif pkt.block == expected and not completed:
                    file.write(pkt.data)
                    expected += 1
                    if len(pkt.data) < BLOCK_SIZE:
                        file.flush()
                        file.close()
                        file = None
                        os.replace(partial, target)
                        completed = True
                        linger_until = time.perf_counter() + min(1.5, self.rto * 3)
                    sock.sendto(TftpPacket(opcode=ACK, block=pkt.block).encode(), client_peer)
        finally:
            if file is not None and not file.closed:
                file.close()
            if not completed:
                partial.unlink(missing_ok=True)
            if own_sock:
                sock.close()

    def _handle_rrq(self, target: Path, client_peer):
        sock, own_sock = self._open_session_socket()
        try:
            if not target.exists() or not target.is_file():
                _send_error(sock, client_peer, 1)
                return
            for block, chunk in _iter_tftp_blocks(target):
                wire = TftpPacket(opcode=DATA, block=block, data=chunk).encode()
                _exchange_data_block(sock, client_peer, wire, block, self.rto, self.retries)
        except (TimeoutError, TftpError, OSError):
            pass
        finally:
            if own_sock:
                sock.close()

    def run(self):
        try:
            while not self.stop.is_set():
                try:
                    incoming, peer = self.sock.recvfrom(2048)
                except socket.timeout:
                    continue
                except OSError:
                    break
                try:
                    pkt = TftpPacket.decode(incoming)
                except ValueError:
                    _send_error(self.sock, peer, 4)
                    continue
                if pkt.opcode not in (RRQ, WRQ):
                    _send_error(self.sock, peer, 4)
                    continue
                try:
                    target = _safe_target(self.root_dir, pkt.filename)
                except PermissionError:
                    _send_error(self.sock, peer, 2)
                    continue
                handler = self._handle_rrq if pkt.opcode == RRQ else self._handle_wrq
                if self.fixed_tid:
                    handler(target, peer)
                else:
                    t = threading.Thread(target=handler, args=(target, peer), daemon=True)
                    t.start()
                    self.threads.append(t)
        finally:
            self.sock.close()


def tftp_put(local_file, remote_name, destination, *, rto=0.3, retries=10):
    local_file = Path(local_file)
    started = time.perf_counter()
    retransmissions = 0
    blocks = 0
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.bind(("0.0.0.0", 0))
        wrq = TftpPacket(opcode=WRQ, filename=remote_name, mode="octet").encode()
        server_tid = None
        for attempt in range(retries + 1):
            sock.sendto(wrq, destination)
            if attempt:
                retransmissions += 1
            deadline = time.perf_counter() + rto
            while time.perf_counter() < deadline:
                sock.settimeout(max(0.005, deadline - time.perf_counter()))
                try:
                    incoming, source = sock.recvfrom(2048)
                except socket.timeout:
                    break
                try:
                    pkt = TftpPacket.decode(incoming)
                except ValueError:
                    continue
                if pkt.opcode == ERROR:
                    raise TftpError(pkt.error_code, pkt.error_msg)
                if pkt.opcode == ACK and pkt.block == 0:
                    server_tid = source
                    break
            if server_tid is not None:
                break
        if server_tid is None:
            raise TimeoutError("TFTP WRQ 未收到 ACK(0)")
        for block, chunk in _iter_tftp_blocks(local_file):
            wire = TftpPacket(opcode=DATA, block=block, data=chunk).encode()
            retransmissions += _exchange_data_block(sock, server_tid, wire, block, rto, retries)
            blocks += 1
    return dict(success=True, file_bytes=local_file.stat().st_size, blocks=blocks,
                retransmissions=retransmissions, elapsed_seconds=time.perf_counter() - started,
                server_tid=server_tid)


def tftp_get(remote_name, local_file, destination, *, rto=0.3, retries=10):
    local_file = Path(local_file)
    partial = Path(str(local_file) + ".part")
    started = time.perf_counter()
    retransmissions = 0
    expected = 1
    server_tid = None
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.bind(("0.0.0.0", 0))
        rrq = TftpPacket(opcode=RRQ, filename=remote_name, mode="octet").encode()
        file = None
        completed = False
        try:
            last_sent = rrq
            last_target = destination
            consecutive_timeouts = 0
            while True:
                sock.sendto(last_sent, last_target)
                deadline = time.perf_counter() + rto
                got_next = False
                while time.perf_counter() < deadline:
                    sock.settimeout(max(0.005, deadline - time.perf_counter()))
                    try:
                        incoming, source = sock.recvfrom(2048)
                    except socket.timeout:
                        break
                    if server_tid is not None and source != server_tid:
                        _send_error(sock, source, 5)
                        continue
                    try:
                        pkt = TftpPacket.decode(incoming)
                    except ValueError:
                        continue
                    if pkt.opcode == ERROR:
                        raise TftpError(pkt.error_code, pkt.error_msg)
                    if pkt.opcode != DATA:
                        continue
                    if server_tid is None:
                        server_tid = source
                        last_target = server_tid
                    if pkt.block == expected:
                        if file is None:
                            file = partial.open("wb")
                        file.write(pkt.data)
                        expected += 1
                        ack = TftpPacket(opcode=ACK, block=pkt.block).encode()
                        sock.sendto(ack, server_tid)
                        last_sent = ack
                        got_next = True
                        consecutive_timeouts = 0
                        if len(pkt.data) < BLOCK_SIZE:
                            file.flush()
                            file.close()
                            file = None
                            os.replace(partial, local_file)
                            completed = True
                            return dict(success=True, file_bytes=local_file.stat().st_size,
                                        blocks=pkt.block, retransmissions=retransmissions,
                                        elapsed_seconds=time.perf_counter() - started,
                                        server_tid=server_tid)
                        break
                    elif pkt.block < expected:
                        sock.sendto(TftpPacket(opcode=ACK, block=pkt.block).encode(), server_tid)
                if not got_next:
                    retransmissions += 1
                    consecutive_timeouts += 1
                    if consecutive_timeouts > retries:
                        raise TimeoutError("TFTP RRQ 重传超时")
        finally:
            if file is not None and not file.closed:
                file.close()
            if not completed:
                partial.unlink(missing_ok=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("serve", help="启动 RFC 1350 TFTP 服务端")
    s.add_argument("dir", type=Path)
    s.add_argument("--bind", type=address, default=("127.0.0.1", 6969))
    s.add_argument("--rto", type=float, default=0.3)
    s.add_argument("--retries", type=int, default=10)
    s.add_argument("--fixed-tid", action="store_true")
    p = sub.add_parser("put", help="上传文件（WRQ）")
    p.add_argument("file", type=Path)
    p.add_argument("--name", default=None)
    p.add_argument("--to", type=address, default=("127.0.0.1", 6969))
    p.add_argument("--rto", type=float, default=0.3)
    p.add_argument("--retries", type=int, default=10)
    g = sub.add_parser("get", help="下载文件（RRQ）")
    g.add_argument("remote_name")
    g.add_argument("output", type=Path)
    g.add_argument("--from", dest="src", type=address, default=("127.0.0.1", 6969))
    g.add_argument("--rto", type=float, default=0.3)
    g.add_argument("--retries", type=int, default=10)
    args = parser.parse_args()
    if args.cmd == "serve":
        server = TftpServer(args.dir, args.bind, rto=args.rto, retries=args.retries, fixed_tid=args.fixed_tid)
        print(f"TFTP 服务端监听 {server.address}，目录：{args.dir.resolve()}", flush=True)
        try:
            server.run()
        except KeyboardInterrupt:
            server.stop.set()
    elif args.cmd == "put":
        res = tftp_put(args.file, args.name or args.file.name, args.to, rto=args.rto, retries=args.retries)
        print(res)
    else:
        res = tftp_get(args.remote_name, args.output, args.src, rto=args.rto, retries=args.retries)
        print(res)


if __name__ == "__main__":
    main()
