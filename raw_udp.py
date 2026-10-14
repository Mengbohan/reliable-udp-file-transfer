"""裸 UDP 对照：相同分块和报头，仅发送一次，按到达顺序写入。"""
from contextlib import closing
from pathlib import Path
import socket
import threading
import time

from protocol import DATA, HEADER, Packet, EventLog


class RawReceiver:
    def __init__(self, output, bind=("127.0.0.1", 0), *, log=None):
        self.output = Path(output)
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1024 * 1024)
        self.sock.bind(bind)
        self.sock.settimeout(0.02)
        self.address = self.sock.getsockname()
        self.stop = threading.Event()
        self.received_packets = 0
        self.last_received_at = None
        self.first_received_at = None
        self.error = None
        self.events = EventLog(log)

    def run(self):
        try:
            with self.output.open("wb") as file:
                while not self.stop.is_set():
                    try:
                        wire, _ = self.sock.recvfrom(65535)
                    except socket.timeout:
                        continue
                    # 不调用 Packet.decode：不做应用层检错、排序或去重。
                    file.write(wire[HEADER.size:])
                    self.received_packets += 1
                    self.last_received_at = time.perf_counter()
                    if self.first_received_at is None:
                        self.first_received_at = self.last_received_at
                    self.events.write("receive", arrival=self.received_packets,
                                      bytes=len(wire), payload_bytes=len(wire[HEADER.size:]))
        except OSError as exc:
            self.error = str(exc)
        finally:
            self.events.write("result", received_packets=self.received_packets, error=self.error)
            self.events.close()
            self.sock.close()


def send_raw(source, destination, *, block_size=1024, interval=0.001, session=1, log=None):
    started = time.perf_counter()
    count = byte_count = 0
    last_send = 0.0
    with (closing(EventLog(log)) as events,
          socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock,
          Path(source).open("rb") as file):
        for block, payload in enumerate(iter(lambda: file.read(block_size), b""), 1):
            pause = interval - (time.perf_counter() - last_send)
            if pause > 0:
                time.sleep(pause)
            wire = Packet(DATA, session, block, payload).encode()
            sock.sendto(wire, destination)
            last_send = time.perf_counter()
            count += 1
            byte_count += len(wire)
            events.write("send", block=block, bytes=len(wire))
    return dict(success=True, sent_packets=count, sent_bytes=byte_count, retransmissions=0,
                retransmitted_bytes=0, timeouts=0, invalid_acks=0, stale_acks=0,
                ack_wait_seconds=0.0, elapsed_seconds=time.perf_counter() - started,
                started_at=started, finished_at=time.perf_counter(), error="")
