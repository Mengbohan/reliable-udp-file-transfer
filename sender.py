"""发送端：每次只允许一个报文未被确认，超时重发相同字节。"""
import argparse
import json
import math
from pathlib import Path
import secrets
import socket
import time

from protocol import ACK, DATA, FIN, START, MAX_PAYLOAD, Packet, EventLog, address, md5_file


def send_file(source, destination, *, rto=0.5, retries=20, block_size=1024,
              interval=0.001, timeout=600, session=None, log=None):
    if not math.isfinite(rto) or rto <= 0 or not math.isfinite(timeout) or timeout <= 0:
        raise ValueError("rto 和 timeout 必须为正数")
    if retries < 0 or not 1 <= block_size <= MAX_PAYLOAD or interval < 0:
        raise ValueError("重试次数、分块大小或发送间隔无效")
    source = Path(source)
    file_size = source.stat().st_size
    if math.ceil(file_size / block_size) + 1 > 0xffffffff:
        raise ValueError("文件块号超出范围")
    digest = md5_file(source)
    session = secrets.randbits(64) if session is None else session
    events = EventLog(log)
    stats = dict(success=False, file_bytes=file_size, source_md5=digest, session=session,
                 sent_packets=0, sent_bytes=0, retransmissions=0, retransmitted_bytes=0,
                 timeouts=0, invalid_acks=0, stale_acks=0, ack_wait_seconds=0.0,
                 elapsed_seconds=0.0, error="")
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1024 * 1024)
    sock.connect(destination)
    started = time.perf_counter()
    last_send = 0.0

    def exchange(packet):
        nonlocal last_send
        wire = packet.encode()
        for attempt in range(retries + 1):
            pause = interval - (time.perf_counter() - last_send)
            if pause > 0:
                time.sleep(pause)
            if time.perf_counter() - started >= timeout:
                raise TimeoutError("达到整次传输时间上限")
            sock.send(wire)
            last_send = time.perf_counter()
            stats["sent_packets"] += 1
            stats["sent_bytes"] += len(wire)
            if attempt:
                stats["retransmissions"] += 1
                stats["retransmitted_bytes"] += len(wire)
            events.write("send", kind=packet.kind, block=packet.block, seq=packet.seq,
                         attempt=attempt, bytes=len(wire))
            deadline = min(last_send + rto, started + timeout)
            try:
                while time.perf_counter() < deadline:
                    sock.settimeout(max(0.000001, deadline - time.perf_counter()))
                    try:
                        received = sock.recv(65535)
                    except socket.timeout:
                        break
                    try:
                        ack = Packet.decode(received)
                    except ValueError:
                        stats["invalid_acks"] += 1
                        continue
                    if (ack.kind, ack.session, ack.block, ack.payload) == (ACK, session, packet.block, b""):
                        events.write("ack", block=ack.block, seq=ack.seq)
                        return
                    stats["stale_acks"] += 1
            finally:
                stats["ack_wait_seconds"] += time.perf_counter() - last_send
            stats["timeouts"] += 1
            events.write("timeout", block=packet.block, attempt=attempt)
        raise TimeoutError(f"块 {packet.block} 在 {retries} 次重传后仍未获得确认")

    try:
        metadata = json.dumps({"size": file_size, "block_size": block_size,
                               "rto": rto, "retries": retries}).encode()
        exchange(Packet(START, session, 0, metadata))
        block = 1
        with source.open("rb") as file:
            for payload in iter(lambda: file.read(block_size), b""):
                exchange(Packet(DATA, session, block, payload))
                block += 1
        exchange(Packet(FIN, session, block, digest.encode("ascii")))
        stats["success"] = True
    except (TimeoutError, OSError) as exc:
        stats["error"] = str(exc)
        events.write("failed", reason=str(exc))
    finally:
        stats["elapsed_seconds"] = time.perf_counter() - started
        events.write("result", **stats)
        events.close()
        sock.close()
    return stats


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("file", type=Path)
    parser.add_argument("--to", type=address, default=("127.0.0.1", 9001))
    parser.add_argument("--rto", type=float, default=0.5)
    parser.add_argument("--retries", type=int, default=20)
    parser.add_argument("--interval", type=float, default=0.001)
    parser.add_argument("--log", default="sender.jsonl")
    args = parser.parse_args()
    result = send_file(args.file, args.to, rto=args.rto, retries=args.retries,
                       interval=args.interval, log=args.log)
    print(json.dumps(result, ensure_ascii=False, indent=2))
    raise SystemExit(0 if result["success"] else 1)


if __name__ == "__main__":
    main()
