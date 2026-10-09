"""一键启动真实 UDP sockets，逐轮保存文件、事件日志和实验数据。"""
import argparse
import csv
from dataclasses import asdict
from datetime import datetime
import hashlib
import json
from pathlib import Path
import platform
import random
import sys
import threading
import time

from channel import Channel, Link
from protocol import md5_file
from raw_udp import RawReceiver, send_raw
from receiver import Receiver
from sender import send_file


def make_file(path, size, seed=20261009):
    rng = random.Random(seed)
    with Path(path).open("wb") as file:
        while size:
            n = min(size, 65536)
            file.write(rng.randbytes(n))
            size -= n


def equal_files(a, b):
    if not Path(b).exists() or Path(a).stat().st_size != Path(b).stat().st_size:
        return False
    with Path(a).open("rb") as f, Path(b).open("rb") as g:
        while True:
            x, y = f.read(65536), g.read(65536)
            if x != y:
                return False
            if not x:
                return True


def run_case(source, folder, mode="reliable", forward=None, backward=None, seed=1,
             rto=0.5, retries=20, interval=0.001, fault=None, timeout=600):
    folder = Path(folder)
    folder.mkdir(parents=True, exist_ok=False)
    source = Path(source)
    output = folder / "received.bin"
    forward, backward = forward or Link(), backward or Link()
    if mode not in ("raw", "reliable"):
        raise ValueError("mode 必须为 raw 或 reliable")
    receiver = (Receiver(output, ("127.0.0.1", 0), log=folder / "receiver.jsonl")
                if mode == "reliable" else RawReceiver(output, log=folder / "receiver.jsonl"))
    proxy = Channel(receiver.address, ("127.0.0.1", 0), forward=forward, backward=backward,
                    seed=seed, log=folder / "channel.jsonl", fault=fault)
    threads = [threading.Thread(target=receiver.run), threading.Thread(target=proxy.run)]
    for thread in threads:
        thread.start()
    try:
        if mode == "reliable":
            sent = send_file(source, proxy.address, rto=rto, retries=retries,
                             interval=interval, timeout=timeout, log=folder / "sender.jsonl")
        else:
            sent = send_raw(source, proxy.address, interval=interval, log=folder / "sender.jsonl")
        drained = proxy.drain(sent["sent_packets"], timeout=max(5, forward.delay +
                              backward.delay + forward.max_extra_delay + backward.max_extra_delay + 1))
        # 代理清空之后等待接收线程消费内核缓冲；其开销不算传输时间。
        if mode == "raw":
            deadline = time.perf_counter() + 2
            while receiver.received_packets < proxy.stats["f_forwarded"] and time.perf_counter() < deadline:
                time.sleep(0.01)
            last = receiver.last_received_at or sent["finished_at"]
            sent["elapsed_seconds"] = max(last, sent["finished_at"]) - sent["started_at"]
    finally:
        proxy.stop.set()
        receiver.stop.set()
        for thread in threads:
            thread.join(3)
        if any(t.is_alive() for t in threads):
            raise RuntimeError("工作线程未退出")
    if proxy.error:
        raise RuntimeError(proxy.error)
    if mode == "raw" and receiver.error:
        raise RuntimeError(receiver.error)
    size = source.stat().st_size
    received_md5 = md5_file(output) if output.exists() else ""
    source_md5 = md5_file(source)
    identical = equal_files(source, output)
    stats = receiver.stats if mode == "reliable" else {}
    file_complete = bool(identical and received_md5 == source_md5)
    complete = bool(sent["success"] and file_complete and drained)
    error = sent["error"] or stats.get("error", "")
    if not error and not drained:
        error = "代理未在收尾时限内排空"
    if not error and not file_complete:
        error = "接收文件未通过长度、MD5或逐字节检查"
    result = dict(mode=mode, seed=seed, file_bytes=size, rto_seconds=rto,
                  retries_limit=retries, interval_seconds=interval,
                  **{f"forward_{k}": v for k, v in asdict(forward).items()},
                  **{f"backward_{k}": v for k, v in asdict(backward).items()},
                  success=complete, file_complete=file_complete,
                  sender_success=sent["success"], bytes_equal=identical,
                  source_md5=source_md5, received_md5=received_md5,
                  received_bytes=output.stat().st_size if output.exists() else 0,
                  elapsed_seconds=sent["elapsed_seconds"],
                  goodput_bytes_per_second=size / sent["elapsed_seconds"] if complete else 0,
                  sent_packets=sent["sent_packets"], sent_bytes=sent["sent_bytes"],
                  retransmissions=sent["retransmissions"], retransmitted_bytes=sent["retransmitted_bytes"],
                  ack_wait_seconds=sent["ack_wait_seconds"], timeouts=sent["timeouts"],
                  invalid_acks=sent["invalid_acks"], stale_acks=sent["stale_acks"],
                  receiver_duplicates=stats.get("duplicates", 0),
                  receiver_invalid=stats.get("invalid_packets", 0),
                  receiver_written_blocks=stats.get("written_blocks", 0),
                  ack_bytes=stats.get("ack_bytes", 0), channel_drained=drained,
                  error=error)
    for direction in ("f", "b"):
        for metric in ("received", "forwarded", "dropped", "corrupted", "delayed"):
            key = direction + "_" + metric
            result[key] = proxy.stats[key]
    (folder / "result.json").write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    return result


def scenarios(suite):
    cases = [("baseline", Link(), Link()),
             ("data_loss_10", Link(loss=0.1), Link()),
             ("data_loss_30", Link(loss=0.3), Link())]
    if suite == "full":
        cases += [("data_corrupt_10", Link(corrupt=0.1), Link()),
                  ("data_corrupt_30", Link(corrupt=0.3), Link()),
                  ("ack_loss_30", Link(), Link(loss=0.3)),
                  ("ack_corrupt_30", Link(), Link(corrupt=0.3)),
                  ("delay_20ms", Link(delay=0.02), Link(delay=0.02)),
                  ("delay_50ms", Link(delay=0.05), Link(delay=0.05)),
                  ("reorder", Link(reorder=0.2), Link(reorder=0.2)),
                  ("combined", Link(loss=0.1, corrupt=0.1, reorder=0.2),
                   Link(loss=0.1, corrupt=0.1, reorder=0.2))]
    return cases


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--suite", choices=["core", "full"], default="core")
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument("--size", type=int, default=65536, help="文件字节数")
    parser.add_argument("--rto", type=float, default=0.5)
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()
    if args.repeats < 1 or args.size < 0:
        parser.error("重复次数须为正，文件大小不能为负")
    out = args.out or Path("results") / datetime.now().strftime("%Y%m%d-%H%M%S")
    out.mkdir(parents=True, exist_ok=False)
    source = out / "source.bin"
    make_file(source, args.size)
    environment = dict(python=sys.version, platform=platform.platform(), suite=args.suite,
                       repeats=args.repeats, size=args.size, rto=args.rto,
                       started=datetime.now().astimezone().isoformat(),
                       clock="time.perf_counter", source_md5=md5_file(source),
                       code_sha256={p.name: hashlib.sha256(p.read_bytes()).hexdigest()
                                    for p in sorted(Path(__file__).parent.glob("*.py"))},
                       note="顺序运行；每轮为独立真实 UDP sockets；种子不代表不同协议逐包故障完全相同")
    (out / "environment.json").write_text(json.dumps(environment, ensure_ascii=False, indent=2), encoding="utf-8")
    with (out / "raw.csv").open("w", newline="", encoding="utf-8-sig") as file:
        writer = None
        for scenario, forward, backward in scenarios(args.suite):
            for repeat in range(1, args.repeats + 1):
                # 交替两种协议的先后顺序，降低固定执行顺序造成的偏差。
                for mode in (["raw", "reliable"] if repeat % 2 else ["reliable", "raw"]):
                    name = f"{scenario}_{mode}_{repeat}"
                    result = run_case(source, out / name, mode, forward, backward,
                                      seed=20261000 + repeat, rto=args.rto)
                    row = dict(scenario=scenario, repeat=repeat, case=name, **result)
                    if writer is None:
                        writer = csv.DictWriter(file, fieldnames=list(row))
                        writer.writeheader()
                    writer.writerow(row)
                    file.flush()
                    print(f"{name}: complete={result['file_complete']} success={result['success']} "
                          f"time={result['elapsed_seconds']:.3f}s "
                          f"retries={result['retransmissions']}", flush=True)
    from summarize import summarize
    summarize(out)
    print(f"结果已保存到 {out.resolve()}")


if __name__ == "__main__":
    main()
