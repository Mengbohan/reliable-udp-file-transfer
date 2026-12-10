"""接收端：临时文件只顺序写一次，长度与 MD5 通过后再发布最终文件。"""
import argparse
import hashlib
import json
import math
import os
from pathlib import Path
import socket
import threading
import time

from protocol import START, DATA, ACK, FIN, MAX_PAYLOAD, Packet, EventLog, address


class Receiver:
    def __init__(self, output, bind=("127.0.0.1", 9002), *, log=None, idle_timeout=30,
                 overwrite=False):
        self.output = Path(output)
        self.partial = Path(str(self.output) + ".part")
        if not overwrite and (self.output.exists() or self.partial.exists()):
            raise FileExistsError(f"输出已存在：{self.output}（或 .part 文件）")
        self.output.parent.mkdir(parents=True, exist_ok=True)
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1024 * 1024)
        self.sock.bind(bind)
        self.sock.settimeout(0.02)
        self.address = self.sock.getsockname()
        self.stop = threading.Event()
        self.events = EventLog(log)
        self.idle_timeout = idle_timeout
        self.stats = dict(success=False, received_bytes=0, written_blocks=0, duplicates=0,
                          invalid_packets=0, rejected_packets=0, ack_bytes=0, error="")
        self.session = None
        self.peer = None
        self.expected = 1
        self.file = None
        self.digest = hashlib.md5()
        self.metadata = None
        self.completed_at = None
        self.linger = 0
        self.first_received_at = None
        self.last_received_at = None

    def ack(self, packet):
        wire = Packet(ACK, packet.session, packet.block).encode()
        self.sock.sendto(wire, self.peer)
        self.stats["ack_bytes"] += len(wire)
        self.events.write("ack", block=packet.block, seq=packet.seq)

    def reject(self, reason, kind=None, block=None):
        self.stats["rejected_packets"] += 1
        self.events.write("reject", reason=reason, kind=kind, block=block)

    def process(self, wire, peer):
        try:
            packet = Packet.decode(wire)
        except ValueError:
            self.stats["invalid_packets"] += 1
            self.events.write("invalid")
            return
        if self.session is None:
            if packet.kind != START or packet.block != 0:
                self.reject("before_start", packet.kind, packet.block)
                return
            try:
                metadata = json.loads(packet.payload)
                size, block_size = metadata["size"], metadata["block_size"]
                rto, retries = metadata["rto"], metadata["retries"]
                adaptive = metadata.get("adaptive_rto", False)
                if (type(size) is not int or size < 0 or type(block_size) is not int
                        or not 1 <= block_size <= MAX_PAYLOAD or type(retries) is not int
                        or not 0 <= retries <= 1000 or isinstance(rto, bool)
                        or not isinstance(rto, (int, float))
                        or not math.isfinite(rto) or not 0 < rto <= 60
                        or type(adaptive) is not bool):
                    raise ValueError("不合法的 START 元数据")
                if adaptive:
                    max_rto = metadata["max_rto"]
                    backoff = metadata.get("backoff", 2.0)
                    if (isinstance(max_rto, bool) or not isinstance(max_rto, (int, float))
                            or not math.isfinite(max_rto) or not 0 < max_rto <= 60
                            or isinstance(backoff, bool) or not isinstance(backoff, (int, float))
                            or not math.isfinite(backoff) or not 1 <= backoff <= 10):
                        raise ValueError("不合法的自适应 RTO 元数据")
            except (ValueError, KeyError, TypeError):
                self.reject("bad_start_metadata", packet.kind, packet.block)
                return
            self.metadata = metadata
            self.session, self.peer = packet.session, peer
            self.file = self.partial.open("wb")
            if adaptive:
                self.linger = min(120.0, max(rto, metadata["max_rto"]) * (retries + 1) + 2)
            else:
                self.linger = rto * (retries + 1) + 2
            self.events.write("start", session=self.session, **metadata)
            self.ack(packet)
            return
        if packet.session != self.session or peer != self.peer:
            self.reject("session_or_peer_mismatch", packet.kind, packet.block)
            return
        if packet.kind == START and packet.block == 0:
            self.stats["duplicates"] += 1
            self.ack(packet)
        elif packet.kind == DATA:
            if 1 <= packet.block < self.expected:
                self.stats["duplicates"] += 1
                self.events.write("duplicate", block=packet.block)
                self.ack(packet)
            elif packet.block == self.expected and not self.stats["success"]:
                needed = min(self.metadata["block_size"],
                             self.metadata["size"] - self.stats["received_bytes"])
                if needed <= 0 or len(packet.payload) != needed:
                    self.reject("bad_payload_length", packet.kind, packet.block)
                    return
                self.file.write(packet.payload)
                self.digest.update(packet.payload)
                self.stats["received_bytes"] += len(packet.payload)
                self.stats["written_blocks"] += 1
                self.expected += 1
                self.events.write("write", block=packet.block, bytes=len(packet.payload))
                self.ack(packet)
            else:
                self.reject("unexpected_data_block", packet.kind, packet.block)
        elif packet.kind == FIN and packet.block == self.expected:
            if self.stats["success"]:
                if packet.payload == self.digest.hexdigest().encode():
                    self.stats["duplicates"] += 1
                    self.ack(packet)
                return
            if (self.stats["received_bytes"] == self.metadata["size"]
                    and packet.payload == self.digest.hexdigest().encode()):
                self.file.flush()
                self.file.close()
                os.replace(self.partial, self.output)
                self.stats["success"] = True
                self.completed_at = time.perf_counter()
                self.events.write("complete", md5=self.digest.hexdigest())
                self.ack(packet)
            else:
                self.reject("fin_integrity_failed", packet.kind, packet.block)
                self.events.write("integrity_failed")
        else:
            self.reject("unexpected_packet", packet.kind, packet.block)

    def run(self):
        last_activity = time.perf_counter()
        try:
            while not self.stop.is_set():
                now = time.perf_counter()
                if self.completed_at is not None:
                    if now - self.completed_at >= self.linger:
                        break
                elif now - last_activity >= self.idle_timeout:
                    self.stats["error"] = "接收等待超时"
                    break
                try:
                    wire, peer = self.sock.recvfrom(65535)
                except socket.timeout:
                    continue
                last_activity = time.perf_counter()
                self.last_received_at = last_activity
                if self.first_received_at is None:
                    self.first_received_at = last_activity
                self.process(wire, peer)
        except OSError as exc:
            self.stats["error"] = str(exc)
        finally:
            if self.file and not self.file.closed:
                self.file.close()
            self.events.write("result", **self.stats)
            self.events.close()
            self.sock.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--bind", type=address, default=("127.0.0.1", 9002))
    parser.add_argument("--log", default="receiver.jsonl")
    parser.add_argument("--overwrite", action="store_true")
    args = parser.parse_args()
    receiver = Receiver(args.output, args.bind, log=args.log, overwrite=args.overwrite)
    print(f"接收端监听 {receiver.address}，完成后保留结束确认状态，随后自动退出。", flush=True)
    try:
        receiver.run()
    except KeyboardInterrupt:
        pass
    print(json.dumps(receiver.stats, ensure_ascii=False, indent=2))
    raise SystemExit(0 if receiver.stats["success"] else 1)


if __name__ == "__main__":
    main()
