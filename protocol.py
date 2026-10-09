"""应用层报文：UDP 不替我们完成 ACK、排序或重传。"""
from dataclasses import dataclass
import hashlib
import json
from pathlib import Path
import struct

START, DATA, ACK, FIN = 1, 2, 3, 4
NAMES = {START: "START", DATA: "DATA", ACK: "ACK", FIN: "FIN"}
MAGIC = b"RFT1"
# magic / version / kind / session / block / seq / reserved / length / checksum
HEADER = struct.Struct("!4sBBQIBxHH")
MAX_PAYLOAD = 1200


def checksum(data: bytes) -> int:
    """16 位反码和；奇数字节在计算时补零，补零不发送。"""
    if len(data) % 2:
        data += b"\0"
    total = sum(struct.unpack(f"!{len(data) // 2}H", data))
    while total >> 16:
        total = (total & 0xffff) + (total >> 16)
    return (~total) & 0xffff


@dataclass(frozen=True)
class Packet:
    kind: int
    session: int
    block: int
    payload: bytes = b""

    @property
    def seq(self):
        return self.block & 1

    def encode(self):
        if self.kind not in NAMES or len(self.payload) > MAX_PAYLOAD:
            raise ValueError("无效类型或负载过长")
        header = HEADER.pack(MAGIC, 1, self.kind, self.session, self.block,
                             self.seq, len(self.payload), 0)
        value = checksum(header + self.payload)
        return header[:-2] + struct.pack("!H", value) + self.payload

    @classmethod
    def decode(cls, wire):
        if len(wire) < HEADER.size:
            raise ValueError("短报文")
        magic, version, kind, session, block, seq, length, _ = HEADER.unpack_from(wire)
        if magic != MAGIC or version != 1 or kind not in NAMES:
            raise ValueError("报文标识、版本或类型错误")
        if seq != (block & 1) or length > MAX_PAYLOAD or len(wire) != HEADER.size + length:
            raise ValueError("序号或长度错误")
        if checksum(wire) != 0:
            raise ValueError("校验和错误")
        return cls(kind, session, block, wire[HEADER.size:])


def md5_file(path):
    digest = hashlib.md5()
    with Path(path).open("rb") as file:
        for block in iter(lambda: file.read(65536), b""):
            digest.update(block)
    return digest.hexdigest()


class EventLog:
    def __init__(self, path=None):
        self.file = None
        if path:
            Path(path).parent.mkdir(parents=True, exist_ok=True)
            self.file = Path(path).open("w", encoding="utf-8")

    def write(self, event, **fields):
        import time
        if self.file:
            self.file.write(json.dumps({"time": time.perf_counter(), "event": event,
                                       **fields}, ensure_ascii=False) + "\n")

    def close(self):
        if self.file:
            self.file.close()


def address(value):
    host, port = value.rsplit(":", 1)
    port = int(port)
    if not 0 <= port <= 65535:
        raise ValueError("端口须为 0～65535")
    return host, port
