"""双机对照实验：TCP只负责协调和事后校验，文件传输使用UDP。"""
import argparse
import csv
from datetime import datetime
import hashlib
import json
import math
from pathlib import Path
import platform
import re
import shutil
import socket
import statistics
import subprocess
import sys
import threading
import time

from experiment import equal_files, make_file
from protocol import MAX_PAYLOAD, md5_file
from raw_udp import RawReceiver, send_raw
from receiver import Receiver
from sender import send_file
from summarize import chart

VERSION = 1
TRANSFER_TIMEOUT = 600


def send_json(stream, value):
    stream.write(json.dumps(value, ensure_ascii=False).encode("utf-8") + b"\n")
    stream.flush()


def read_json(stream):
    line = stream.readline(65537)
    if not line:
        raise ConnectionError("对端已断开控制连接")
    if len(line) > 65536 or not line.endswith(b"\n"):
        raise ValueError("控制消息过长或不完整")
    value = json.loads(line)
    if not isinstance(value, dict):
        raise ValueError("控制消息必须为对象")
    if value.get("error") and value.get("op") == "error":
        raise RuntimeError(value["error"])
    return value


def save_json(path, value):
    Path(path).write_text(json.dumps(value, ensure_ascii=False, indent=2), encoding="utf-8")


def new_folder(role, out=None):
    folder = Path(out) if out else Path(__file__).parent / "results" / (
        f"lan-{role}-" + datetime.now().strftime("%Y%m%d-%H%M%S-%f"))
    folder.mkdir(parents=True, exist_ok=False)
    return folder


def _decode_console_bytes(data):
    for enc in ("utf-8", "gbk", "cp936"):
        try:
            return data.decode(enc)
        except UnicodeDecodeError:
            continue
    return data.decode("utf-8", errors="replace")


def collect_wifi_info():
    """在 Windows 下脱敏采集当前无线网卡物理指标（不保存 SSID/BSSID 等敏感标识）。"""
    if sys.platform != "win32":
        return {"available": False, "note": "仅在 Windows 下尝试采集 netsh wlan 信息"}
    try:
        proc = subprocess.run(["netsh", "wlan", "show", "interfaces"],
                              capture_output=True, timeout=2, check=False)
    except (OSError, subprocess.SubprocessError) as exc:
        return {"available": False, "note": f"采集失败: {exc}"}
    if proc.returncode != 0:
        return {"available": False, "note": "未检测到可用 WLAN 接口或无线服务未开启"}
    text = _decode_console_bytes(proc.stdout)
    mapping = {
        "状态": "state", "State": "state",
        "无线电类型": "radio_type", "Radio type": "radio_type",
        "频带": "band", "Band": "band",
        "信道": "channel", "Channel": "channel",
        "信号": "signal", "Signal": "signal",
        "接收速率(Mbps)": "receive_rate_mbps", "Receive rate (Mbps)": "receive_rate_mbps",
        "传输速率 (Mbps)": "transmit_rate_mbps", "传输速率(Mbps)": "transmit_rate_mbps",
        "Transmit rate (Mbps)": "transmit_rate_mbps",
    }
    info = {"available": True, "ssid_masked": True}
    for raw_line in text.splitlines():
        if ":" not in raw_line:
            continue
        key, value = raw_line.split(":", 1)
        key = key.strip()
        value = value.strip()
        if key in mapping and value:
            info[mapping[key]] = value
    if len(info) <= 2:
        return {"available": False, "note": "当前无活动 Wi-Fi 连接"}
    return info


def environment():
    return dict(python=sys.version, platform=platform.platform(),
                started=datetime.now().astimezone().isoformat(),
                wifi=collect_wifi_info(),
                code_sha256={p.name: hashlib.sha256(p.read_bytes()).hexdigest()
                             for p in sorted(Path(__file__).parent.glob("*.py"))})


def save_summary(folder, rows):
    if not rows:
        return
    with (folder / "raw.csv").open("w", encoding="utf-8-sig", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    groups = []
    for mode in ("raw", "reliable"):
        group = [r for r in rows if r["mode"] == mode]
        if not group:
            continue
        completed = [r for r in group if r.get("file_complete")]
        successful = [r for r in group if r.get("success")]
        failed = [r for r in group if not r.get("success")]
        active = [r["receiver_active_seconds"] for r in group if r.get("receiver_active_seconds") is not None]
        elapsed_all = [float(r["sender_elapsed_seconds"]) for r in group]
        success_times = [float(r["sender_elapsed_seconds"]) for r in successful]
        failure_times = [float(r["sender_elapsed_seconds"]) for r in failed]
        retries_list = [float(r["retransmissions"]) for r in group]
        rtt_vals = [float(r["rtt_mean_seconds"]) * 1000.0 for r in group
                    if r.get("rtt_samples", 0) and float(r.get("rtt_samples", 0)) > 0]
        goodput_vals = [float(r["file_bytes"]) / float(r["sender_elapsed_seconds"])
                        for r in successful if float(r["sender_elapsed_seconds"]) > 0]
        groups.append(dict(
            scenario=str(group[0].get("scenario", "Wi-Fi")),
            mode=mode,
            rounds=len(group),
            completed=len(completed),
            complete_rate=len(completed) / len(group),
            successful=len(successful),
            success_rate=len(successful) / len(group),
            observed_seconds_mean=statistics.mean(elapsed_all),
            observed_seconds_min=min(elapsed_all),
            observed_seconds_max=max(elapsed_all),
            success_seconds_mean=statistics.mean(success_times) if success_times else "",
            success_seconds_min=min(success_times) if success_times else "",
            success_seconds_max=max(success_times) if success_times else "",
            failure_seconds_mean=statistics.mean(failure_times) if failure_times else "",
            failure_seconds_min=min(failure_times) if failure_times else "",
            failure_seconds_max=max(failure_times) if failure_times else "",
            receiver_active_mean=statistics.mean(active) if active else "",
            retransmissions_mean=statistics.mean(retries_list),
            retransmissions_min=min(retries_list),
            retransmissions_max=max(retries_list),
            retransmitted_bytes_mean=statistics.mean(float(r["retransmitted_bytes"]) for r in group),
            ack_wait_seconds_mean=statistics.mean(float(r["ack_wait_seconds"]) for r in group),
            rtt_mean_ms=statistics.mean(rtt_vals) if rtt_vals else "",
            goodput_kibps_mean=(statistics.mean(goodput_vals) / 1024.0) if (mode == "reliable" and goodput_vals) else 0.0,
        ))
    if groups:
        with (folder / "summary.csv").open("w", encoding="utf-8-sig", newline="") as file:
            writer = csv.DictWriter(file, fieldnames=list(groups[0]))
            writer.writeheader()
            writer.writerows(groups)
        chart(folder / "completeness.svg", groups, "complete_rate", "双机文件完整率", "长度、MD5、逐字节比较全部通过的轮数 / 总轮数")
        chart(folder / "duration.svg", groups, "observed_seconds_mean", "双机发送阶段观测时长（含失败轮次）", "秒；裸 UDP 的短发送时间不表示送达完成时间")
        chart(folder / "retries.svg", groups, "retransmissions_mean", "双机平均重传次数", "次；包括 START、DATA 和 FIN 的重传")
    failure_fields = ["repeat", "mode", "file_complete", "sender_elapsed_seconds", "error"]
    with (folder / "failures.csv").open("w", encoding="utf-8-sig", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=failure_fields, extrasaction="ignore")
        writer.writeheader()
        for row in rows:
            if not row.get("success"):
                failure = dict(row)
                if not failure.get("error"):
                    failure["error"] = ("接收文件未通过完整性检查" if not row.get("file_complete")
                                        else "文件完整但流程未成功；查看逐轮日志")
                writer.writerow(failure)
    lines = ["# 双机实验结果", "", "每轮结果均保留，文件完整性使用长度、MD5和事后逐字节比较。", "",
             "| 方案 | 轮数 | 文件完整轮数 | 流程成功轮数 | 成功发送均值/s | 发送观测范围/s | 接收活动均值/s | 平均重传次数 | 平均重传字节 | 平均ACK等待/s |",
             "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|"]
    for g in groups:
        succ_text = f"{g['success_seconds_mean']:.3f}" if g["success_seconds_mean"] != "" else "—"
        active_text = f"{g['receiver_active_mean']:.3f}" if g["receiver_active_mean"] != "" else "未收到报文"
        lines.append(f"| {g['mode']} | {g['rounds']} | {g['completed']}/{g['rounds']} | "
                     f"{g['successful']}/{g['rounds']} | {succ_text} | "
                     f"{g['observed_seconds_min']:.3f}–{g['observed_seconds_max']:.3f} | "
                     f"{active_text} | {g['retransmissions_mean']:.1f} | "
                     f"{g['retransmitted_bytes_mean']:.0f} | {g['ack_wait_seconds_mean']:.3f} |")
    lines += ["", "## 计时与校验口径", "",
              "- 发送阶段：可靠组从START发送流程开始到最终ACK/失败；裸UDP仅计一次性发送所有块所用时间，不能视为送达完成时间。",
              "- 接收活动：接收端本机从首个收到的UDP报文到最后一个报文的时间跨度；不含首包之前的网络时延，未收到报文时留空。",
              "- observation_seconds在发送端计量，包含UDP发送、接收尾部等待及返回结果元数据的控制开销，不含接收文件回传校验。",
              "- 两台机器的perf_counter时间戳不能直接相减。成功均值仅统计流程成功轮次，失败轮次另见 [failures.csv](failures.csv)。",
              "- 文件回传只在UDP测量结束后进行，回传的是接收端实际所得文件，不补齐、不重排、不修复UDP内容。",
              "- raw.csv保留每轮网络标签、文件大小、RTO、尾部等待、两端统计、失败原因。记录不完整的批次以已有轮数为准。",
              "", "## 逐轮结果", "", "| 轮次 | 方案 | 文件完整 | 流程成功 | 原因 |",
              "|---|---|---|---|---|"]
    for row in rows:
        error = str(row["error"]).replace("|", "/").replace("\n", " ")
        lines.append(f"| {row['repeat']} | {row['mode']} | {row['file_complete']} | {row['success']} | {error or '—'} |")
    lines += ["", "## 图表", "", "![双机文件完整率](completeness.svg)", "", "![双机发送观测时长](duration.svg)", "", "![双机平均重传次数](retries.svg)"]
    (folder / "summary.md").write_text("\n".join(lines) + "\n", encoding="utf-8")


def validate_start(request):
    if request.get("op") != "start" or request.get("mode") not in ("raw", "reliable"):
        raise ValueError("未知的实验请求")
    for key, low, high in (("size", 0, 64 * 1024 * 1024), ("repeat", 1, 100), ("retries", 0, 100)):
        if type(request.get(key)) is not int or not low <= request[key] <= high:
            raise ValueError(f"{key}超出实验范围")
    for key, low, high in (("rto", 0.001, 10), ("interval", 0, 1)):
        value = request.get(key)
        if type(value) not in (int, float) or not math.isfinite(value) or not low <= value <= high:
            raise ValueError(f"{key}超出实验范围")
    block_size = request.get("block_size", 1024)
    if type(block_size) is not int or not 1 <= block_size <= MAX_PAYLOAD:
        raise ValueError("block_size超出实验范围")
    adaptive = request.get("adaptive_rto", False)
    if type(adaptive) is not bool:
        raise ValueError("adaptive_rto必须为布尔值")
    if adaptive:
        for key, low, high in (("min_rto", 0.001, 10), ("max_rto", 0.001, 60)):
            value = request.get(key, 0.05 if key == "min_rto" else 2.0)
            if type(value) not in (int, float) or not math.isfinite(value) or not low <= value <= high:
                raise ValueError(f"{key}超出实验范围")
    if not isinstance(request.get("source_md5"), str) or len(request["source_md5"]) != 32:
        raise ValueError("缺少源文件MD5")


def handle_probe(stream, bind_host):
    """响应发送端的轻量 UDP 连通性预检，不创建实验目录也不写入统计。"""
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind((bind_host, 0))
    sock.settimeout(0.05)
    stop_probe = threading.Event()
    received_tokens = set()

    def echo_worker():
        while not stop_probe.is_set():
            try:
                data, peer = sock.recvfrom(2048)
            except socket.timeout:
                continue
            except OSError:
                break
            if data.startswith(b"RFT1-PROBE:"):
                token = data[len(b"RFT1-PROBE:"):]
                received_tokens.add(token)
                try:
                    sock.sendto(b"RFT1-PONG:" + token, peer)
                except OSError:
                    break

    worker = threading.Thread(target=echo_worker, daemon=True)
    worker.start()
    try:
        send_json(stream, dict(op="probe_ready", udp_port=sock.getsockname()[1]))
        done = read_json(stream)
        if done.get("op") != "probe_done":
            raise ValueError("UDP预检未收到结束通知")
    finally:
        stop_probe.set()
        worker.join(2)
        sock.close()
    send_json(stream, dict(op="probe_result", received_probes=len(received_tokens)))


def probe_udp(stream, host, count=3, timeout=0.4):
    """在正式实验前探测目标机 UDP 是否可达，结果仅作环境诊断。"""
    send_json(stream, dict(op="probe"))
    ready = read_json(stream)
    if ready.get("op") != "probe_ready":
        raise ValueError("接收端未响应 UDP 预检")
    udp_port = int(ready["udp_port"])
    rtts_ms = []
    echo_replies = 0
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.settimeout(timeout)
        for idx in range(count):
            token = f"{idx}:{time.perf_counter_ns()}".encode("ascii")
            started = time.perf_counter()
            try:
                sock.sendto(b"RFT1-PROBE:" + token, (host, udp_port))
                deadline = started + timeout
                while time.perf_counter() < deadline:
                    sock.settimeout(max(0.01, deadline - time.perf_counter()))
                    reply, peer = sock.recvfrom(2048)
                    if peer == (host, udp_port) and reply == b"RFT1-PONG:" + token:
                        echo_replies += 1
                        rtts_ms.append(round((time.perf_counter() - started) * 1000.0, 2))
                        break
            except (socket.timeout, OSError):
                pass
    send_json(stream, dict(op="probe_done"))
    remote = read_json(stream)
    received = remote.get("received_probes")
    if remote.get("op") != "probe_result" or type(received) is not int or not echo_replies <= received <= count:
        raise ValueError("UDP 预检结果无效，请确认双方版本并重试")
    if echo_replies == count:
        status, message = "ok", "全部往返成功"
    elif echo_replies:
        status, message = "partial", "部分探测未在时限内完成往返，建议复测"
    elif received:
        status, message = "no_echo", "对端已收到探测包，本端未及时收到回显，请检查回程或时延"
    else:
        status, message = "no_delivery", "对端未收到探测包，请检查网络、UDP 入站权限或客户端隔离"
    return dict(
        status=status,
        message=message,
        udp_port=udp_port,
        sent_probes=count,
        received_probes=received,
        echo_replies=echo_replies,
        udp_reachable=received > 0 and echo_replies > 0,
        rtt_ms=rtts_ms,
        note="仅反映本次临时端口的探测结果，正式传输另分配端口，预检不计入统计",
    )


def receive_case(stream, request, folder, bind_host, settle):
    validate_start(request)
    folder.mkdir()
    save_json(folder / "request.json", request)
    output = folder / "received.bin"
    receiver = (Receiver(output, (bind_host, 0), log=folder / "receiver.jsonl",
                         idle_timeout=TRANSFER_TIMEOUT + 30)
                if request["mode"] == "reliable" else
                RawReceiver(output, (bind_host, 0), log=folder / "receiver.jsonl"))
    worker = threading.Thread(target=receiver.run)
    worker.start()
    try:
        send_json(stream, dict(op="ready", udp_port=receiver.address[1], case=folder.name, settle=settle))
        done = read_json(stream)
        if done.get("op") != "done":
            raise ValueError("没有收到发送结束通知")
        # 两种方案使用相同的有限尾部观测窗口，TCP不修复任何UDP数据。
        time.sleep(settle)
    finally:
        receiver.stop.set()
        worker.join(3)
        if worker.is_alive():
            raise RuntimeError("接收线程未退出")
    active = (receiver.last_received_at - receiver.first_received_at
              if receiver.first_received_at is not None else None)
    # 可靠组未完成时保留.part，不把它当作成功发布的最终文件。
    received = output if output.exists() else Path(str(output) + ".part")
    receiver_error = receiver.stats["error"] if request["mode"] == "reliable" else receiver.error
    result = dict(op="result", received_bytes=received.stat().st_size if received.exists() else 0,
                  received_md5=md5_file(received) if received.exists() else "",
                  receiver_active_seconds=active, receiver_error=receiver_error or "",
                  receiver_success=receiver.stats["success"] if request["mode"] == "reliable" else None)
    save_json(folder / "receiver-result.json", result)
    send_json(stream, result)
    if received.exists():
        with received.open("rb") as file:
            shutil.copyfileobj(file, stream, 65536)
    stream.flush()
    report = read_json(stream)
    if report.get("op") != "record" or not isinstance(report.get("result"), dict):
        raise ValueError("没有收到逐字节校验结果")
    save_json(folder / "result.json", report["result"])
    send_json(stream, dict(op="saved"))
    return report["result"]


def serve(bind="0.0.0.0", port=9003, out=None, settle=2, once=False):
    root = new_folder("receiver", out)
    save_json(root / "environment.json", environment())
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
        listener.bind((bind, port))
        listener.listen(1)
        print(f"接收端已就绪，控制端口：{listener.getsockname()[1]}", flush=True)
        try:
            ips = sorted({ip for ip in socket.gethostbyname_ex(socket.gethostname())[2]
                          if not ip.startswith("127.")})
        except OSError:
            ips = []
        print(f"候选本机IP：{', '.join(ips) or '请运行 ipconfig 查看Wi-Fi的IPv4地址'}", flush=True)
        print("让另一台电脑输入本机Wi-Fi的IPv4地址；请允许此Python程序的入站TCP和UDP。", flush=True)
        print(f"结果目录：{root.resolve()}\n保持窗口打开，等待发送端；Ctrl+C退出。", flush=True)
        while True:
            connection, peer = listener.accept()
            connection.settimeout(TRANSFER_TIMEOUT + 60)
            batch = root / datetime.now().strftime("%H%M%S-%f")
            batch.mkdir()
            rows = []
            print(f"已连接发送端：{peer[0]}", flush=True)
            with connection, connection.makefile("rwb") as stream:
                try:
                    send_json(stream, dict(op="hello", version=VERSION))
                    while True:
                        request = read_json(stream)
                        op = request.get("op")
                        if op == "quit":
                            break
                        if op == "probe":
                            handle_probe(stream, bind)
                            continue
                        folder = batch / f"case-{len(rows)+1:03d}"
                        row = receive_case(stream, request, folder, bind, settle)
                        rows.append(row)
                        save_summary(batch, rows)
                        print(f"第{row['repeat']}轮 {row['mode']}：完整={row['file_complete']}，"
                              f"流程成功={row['success']}", flush=True)
                except (OSError, ValueError, RuntimeError) as exc:
                    save_json(batch / "interrupted.json", dict(error=str(exc)))
                    print(f"本批实验停止：{exc}。已完成的结果已保留。", flush=True)
                    try:
                        send_json(stream, dict(op="error", error=str(exc)))
                    except OSError:
                        pass
            print(f"本批结果：{batch.resolve()}", flush=True)
            if once:
                return root
            print("继续等待下一批实验……", flush=True)


def run_client(host, port=9003, source=None, size=65536, repeats=5, mode="both",
               rto=0.5, retries=20, interval=0.001, label="Wi-Fi", out=None,
               block_size=1024, adaptive_rto=False, min_rto=0.05, max_rto=2.0,
               probe=True, note="", require_probe=False):
    if require_probe and not probe:
        raise ValueError("严格预检不能与跳过预检同时使用")
    # 参数在创建文件和连接前校验，避免错误输入产生半成品实验。
    actual_size = Path(source).stat().st_size if source else size
    if mode not in ("both", "raw", "reliable"):
        raise ValueError("mode必须为both、raw或reliable")
    validate_start(dict(op="start", mode="raw", size=actual_size, repeat=repeats,
                        rto=rto, retries=retries, interval=interval,
                        block_size=block_size, adaptive_rto=adaptive_rto,
                        min_rto=min_rto, max_rto=max_rto, source_md5="0" * 32))
    folder = new_folder("sender", out)
    snapshot = folder / "source.bin"
    if source:
        shutil.copyfile(source, snapshot)
    else:
        make_file(snapshot, size)
    digest = md5_file(snapshot)
    env_data = dict(environment(), receiver=host, control_port=port,
                    label=label, note=note, file_bytes=snapshot.stat().st_size,
                    block_size=block_size, source_md5=digest, repeats=repeats,
                    mode=mode, rto=rto, adaptive_rto=adaptive_rto,
                    min_rto=min_rto, max_rto=max_rto, retries=retries, interval=interval,
                    transport="UDP数据；TCP协调及测量结束后的接收文件校验")
    save_json(folder / "environment.json", env_data)
    rows = []
    print(f"正在连接 {host}:{port}；结果将保存到 {folder.resolve()}", flush=True)
    try:
        with socket.create_connection((host, port), timeout=10) as control:
            control.settimeout(TRANSFER_TIMEOUT + 60)
            destination = control.getpeername()[0]
            if destination.startswith("127."):
                print("提示：当前是本机回环自检，不能作为真实Wi-Fi测试结果。", flush=True)
            with control.makefile("rwb") as stream:
                hello = read_json(stream)
                if hello.get("op") != "hello" or hello.get("version") != VERSION:
                    raise ValueError("双机工具版本不匹配，请在两端使用同一份项目")
                if probe:
                    probe_info = probe_udp(stream, destination)
                    env_data["udp_probe"] = probe_info
                    save_json(folder / "environment.json", env_data)
                    passed = probe_info["status"] == "ok"
                    total = probe_info["sent_probes"]
                    rtts = probe_info["rtt_ms"]
                    rtt_desc = f"{statistics.mean(rtts):.2f} ms" if rtts else "—"
                    print(f"UDP 预检{'通过' if passed else '警告'}：对端收到 {probe_info['received_probes']}/{total}，"
                          f"本端回显 {probe_info['echo_replies']}/{total}，RTT 均值 {rtt_desc}。"
                          f"{probe_info['message']}。{probe_info['note']}。", flush=True)
                    if require_probe and not passed:
                        send_json(stream, dict(op="quit"))
                        raise RuntimeError("严格预检未通过，未开始正式传输")
                for repeat in range(1, repeats + 1):
                    modes = (["raw", "reliable"] if repeat % 2 else ["reliable", "raw"]) if mode == "both" else [mode]
                    for current in modes:
                        case = folder / f"{current}-{repeat}"
                        case.mkdir()
                        start_msg = dict(op="start", mode=current, size=snapshot.stat().st_size,
                                         repeat=repeat, rto=rto, retries=retries, interval=interval,
                                         source_md5=digest, label=label)
                        if block_size != 1024:
                            start_msg["block_size"] = block_size
                        if adaptive_rto:
                            start_msg.update({"adaptive_rto": True, "min_rto": min_rto, "max_rto": max_rto})
                        send_json(stream, start_msg)
                        ready = read_json(stream)
                        if ready.get("op") != "ready":
                            raise ValueError("接收端没有准备好")
                        target = (destination, int(ready["udp_port"]))
                        print(f"第{repeat}/{repeats}轮 {current}，UDP目标 {target[0]}:{target[1]}……", flush=True)
                        started = time.perf_counter()
                        if current == "reliable":
                            sent = send_file(snapshot, target, rto=rto, retries=retries,
                                             block_size=block_size, interval=interval,
                                             adaptive_rto=adaptive_rto, min_rto=min_rto,
                                             max_rto=max_rto, log=case / "sender.jsonl")
                        else:
                            sent = send_raw(snapshot, target, block_size=block_size,
                                            interval=interval, log=case / "sender.jsonl")
                        send_json(stream, dict(op="done"))
                        remote = read_json(stream)
                        observed = time.perf_counter() - started
                        if remote.get("op") != "result" or type(remote.get("received_bytes")) is not int or remote["received_bytes"] < 0:
                            raise ValueError("接收端结果无效")
                        returned = case / "received-copy.bin"
                        with returned.open("wb") as file:
                            remaining = remote["received_bytes"]
                            while remaining:
                                block = stream.read(min(65536, remaining))
                                if not block:
                                    raise ConnectionError("接收文件回传中断，不能完成逐字节校验")
                                file.write(block)
                                remaining -= len(block)
                        identical = equal_files(snapshot, returned)
                        complete = identical and remote["received_md5"] == digest and md5_file(returned) == digest
                        success = bool(complete and sent["success"] and not remote["receiver_error"]
                                       and (current == "raw" or remote["receiver_success"]))
                        error = sent["error"] or remote["receiver_error"]
                        if not error and not complete:
                            error = "接收文件未通过长度、MD5或逐字节检查"
                        row = dict(scenario=label, mode=current, repeat=repeat, file_bytes=snapshot.stat().st_size,
                                   block_size=block_size,
                                   rto_mode=("adaptive" if adaptive_rto else "fixed") if current == "reliable" else "none",
                                   source_md5=digest, received_md5=remote["received_md5"],
                                   received_bytes=remote["received_bytes"], bytes_equal=identical,
                                   file_complete=complete, success=success, sender_success=sent["success"],
                                   sender_elapsed_seconds=sent["elapsed_seconds"],
                                   receiver_active_seconds=remote["receiver_active_seconds"],
                                   observation_seconds=observed, settle_seconds=ready["settle"],
                                   retransmissions=sent["retransmissions"], retransmitted_bytes=sent["retransmitted_bytes"],
                                   ack_wait_seconds=sent["ack_wait_seconds"], sent_packets=sent["sent_packets"],
                                   rtt_samples=sent.get("rtt_samples", 0),
                                   rtt_mean_seconds=sent.get("rtt_mean_seconds", 0.0),
                                   rto_seconds=rto, final_rto_seconds=sent.get("final_rto_seconds", rto if current == "reliable" else 0.0),
                                   retries_limit=retries, interval_seconds=interval,
                                   receiver_ip=destination, receiver_udp_port=target[1], error=error)
                        save_json(case / "result.json", row)
                        rows.append(row)
                        save_summary(folder, rows)
                        send_json(stream, dict(op="record", result=row))
                        if read_json(stream).get("op") != "saved":
                            raise ValueError("接收端未确认保存结果")
                        print(f"  完整={complete}，流程成功={success}，重传={sent['retransmissions']}次；"
                              f"MD5 {digest} / {remote['received_md5']}", flush=True)
                send_json(stream, dict(op="quit"))
    except (OSError, ValueError, RuntimeError) as exc:
        save_json(folder / "interrupted.json", dict(error=str(exc)))
        raise
    print(f"实验完成：{folder.resolve()}\n打开 summary.md 查看汇总，raw.csv 查看逐轮数据。", flush=True)
    return folder, rows


def diagnose_client(host, port=9003):
    """独立运行 TCP + UDP 双向连通性诊断，不产生实验记录目录。"""
    with socket.create_connection((host, port), timeout=10) as control:
        control.settimeout(15)
        destination = control.getpeername()[0]
        with control.makefile("rwb") as stream:
            hello = read_json(stream)
            if hello.get("op") != "hello" or hello.get("version") != VERSION:
                raise ValueError("双机工具版本不匹配，请在两端使用同一份项目")
            info = probe_udp(stream, destination)
            send_json(stream, dict(op="quit"))
    print(json.dumps({"tcp_connected": True, "receiver_ip": destination,
                      "control_port": port, **info}, ensure_ascii=False, indent=2))
    return info


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="role")
    receiver = sub.add_parser("receive", help="接收电脑：启动后保持窗口打开")
    receiver.add_argument("--bind", default="0.0.0.0")
    receiver.add_argument("--port", type=int, default=9003)
    receiver.add_argument("--settle", type=float, default=2, help="发送结束后的UDP尾部观测秒数")
    receiver.add_argument("--out", type=Path)
    receiver.add_argument("--once", action="store_true", help="一批实验后退出")
    sender = sub.add_parser("send", help="发送电脑：输入接收端IP即可运行对照")
    sender.add_argument("--host")
    sender.add_argument("--port", type=int, default=9003)
    sender.add_argument("--file", type=Path)
    sender.add_argument("--size", type=int, default=65536)
    sender.add_argument("--block-size", type=int, default=1024)
    sender.add_argument("--repeats", type=int, default=5)
    sender.add_argument("--mode", choices=["both", "raw", "reliable"], default="both")
    sender.add_argument("--rto", type=float, default=0.5)
    sender.add_argument("--adaptive-rto", action="store_true")
    sender.add_argument("--min-rto", type=float, default=0.05)
    sender.add_argument("--max-rto", type=float, default=2.0)
    sender.add_argument("--retries", type=int, default=20)
    sender.add_argument("--interval", type=float, default=0.001)
    sender.add_argument("--label", default="Wi-Fi")
    sender.add_argument("--note", default="")
    probes = sender.add_mutually_exclusive_group()
    probes.add_argument("--no-probe", action="store_true")
    probes.add_argument("--require-probe", action="store_true", help="仅在 UDP 预检全部往返成功时开始传输")
    sender.add_argument("--out", type=Path)
    diag = sub.add_parser("diagnose", help="发送端执行 TCP + UDP 连通性自检")
    diag.add_argument("--host", required=True)
    diag.add_argument("--port", type=int, default=9003)
    args = parser.parse_args()
    try:
        if args.role is None:
            choice = input("本电脑角色：1 接收端 / 2 发送端：").strip()
            if choice not in ("1", "2"):
                raise ValueError("请输入1或2")
            args = parser.parse_args(["receive" if choice == "1" else "send"])
        if args.role == "receive":
            if not math.isfinite(args.settle) or not 0 <= args.settle <= 30:
                raise ValueError("尾部等待须为0～30秒")
            serve(args.bind, args.port, args.out, args.settle, args.once)
        elif args.role == "diagnose":
            info = diagnose_client(args.host, args.port)
            return {"ok": 0, "partial": 3}.get(info["status"], 1)
        else:
            if not args.host:
                args.host = input("接收电脑的Wi-Fi IPv4地址：").strip()
                if not args.host:
                    raise ValueError("接收端地址不能为空")
                path = input("待发文件路径（回车自动生成64KiB测试文件）：").strip().strip('"')
                if path:
                    args.file = Path(path)
                args.label = input("网络条件标签（如近距离/隔墙；回车为Wi-Fi）：").strip() or "Wi-Fi"
                rounds = input("每种方案重复次数（回车为5）：").strip()
                if rounds:
                    args.repeats = int(rounds)
            _, rows = run_client(args.host, args.port, args.file, args.size, args.repeats,
                                 args.mode, args.rto, args.retries, args.interval, args.label, args.out,
                                 block_size=args.block_size, adaptive_rto=args.adaptive_rto,
                                 min_rto=args.min_rto, max_rto=args.max_rto,
                                 probe=not args.no_probe, note=args.note, require_probe=args.require_probe)
            if any(not r["success"] for r in rows if r["mode"] == "reliable"):
                print("存在可靠传输失败轮次，请检查日志、Wi-Fi连通性及防火墙。")
                return 1
        return 0
    except KeyboardInterrupt:
        print("\n已停止；已完成的实验结果已保留。")
        return 130
    except (OSError, ValueError, RuntimeError) as exc:
        print(f"运行失败：{exc}\n请检查接收端窗口、IPv4地址、Python入站TCP/UDP权限及Wi-Fi客户端隔离。")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
