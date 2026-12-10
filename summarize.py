"""仅用标准库生成汇总 CSV、Markdown 和可缩放 SVG 图表。"""
import argparse
from collections import defaultdict
import csv
from html import escape
from pathlib import Path
import statistics


MODE_STYLE = {
    "raw": ("#cc7137", "裸 UDP"),
    "reliable": ("#2868a9", "可靠协议"),
    "rto_100ms": ("#cc7137", "RTO 100ms"),
    "rto_500ms": ("#2868a9", "RTO 500ms"),
    "rto_1000ms": ("#7b4ea3", "RTO 1000ms"),
    "adaptive_rto": ("#2e8b57", "自适应 RTO"),
    "block_512B": ("#cc7137", "分块 512B"),
    "block_1024B": ("#2868a9", "分块 1024B"),
}
PALETTE = ["#cc7137", "#2868a9", "#2e8b57", "#7b4ea3", "#c0392b", "#008080"]


def chart(path, groups, field, title, unit):
    names = list(dict.fromkeys(row["scenario"] for row in groups))
    distinct_modes = list(dict.fromkeys(row["mode"] for row in groups))
    is_pair = set(distinct_modes).issubset({"raw", "reliable"})
    modes = ["raw", "reliable"] if is_pair else distinct_modes
    row_step = max(58, 22 + len(modes) * 22)
    height = 95 + len(names) * row_step
    width, left, plot_width = 1120, 210, 720
    maximum = max((float(row[field]) for row in groups if row[field] != ""), default=1) or 1
    if field == "complete_rate":
        maximum = 1
    parts = [f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" viewBox="0 0 {width} {height}">',
             '<rect width="100%" height="100%" fill="white"/>',
             '<g font-family="Arial,Microsoft YaHei,sans-serif" fill="#172033">',
             f'<text x="20" y="30" font-size="20">{escape(title)}</text>']
    legend_x = max(360, width - 20 - len(modes) * 135)
    for idx, mode in enumerate(modes):
        color, label = MODE_STYLE.get(mode, (PALETTE[idx % len(PALETTE)], mode))
        parts.append(f'<rect x="{legend_x}" y="15" width="14" height="14" fill="{color}"/>')
        parts.append(f'<text x="{legend_x + 20}" y="28" font-size="13">{escape(label)}</text>')
        legend_x += 135
    for tick in range(5):
        x = left + tick * plot_width / 4
        parts.append(f'<path d="M{x} 60 V{height-35}" stroke="#e1e5ea"/>')
        parts.append(f'<text x="{x}" y="55" text-anchor="middle" font-size="11">{maximum*tick/4:.2f}</text>')
    for i, name in enumerate(names):
        y = 85 + i * row_step
        parts.append(f'<text x="195" y="{y+8}" text-anchor="end" font-size="13">{escape(name)}</text>')
        for j, mode in enumerate(modes):
            row = next((r for r in groups if r["scenario"] == name and r["mode"] == mode), None)
            if row is None:
                parts.append(f'<text x="{left}" y="{y+1+j*22}" font-size="11">未采集</text>')
                continue
            value = float(row[field]) if row[field] != "" else 0.0
            bar = value / maximum * plot_width
            yy = y - 12 + j * 22
            color, _ = MODE_STYLE.get(mode, (PALETTE[j % len(PALETTE)], mode))
            opacity = ' fill-opacity="0.45"' if (field == "observed_seconds_mean" and float(row["complete_rate"]) == 0.0) else ""
            parts.append(f'<rect x="{left}" y="{yy}" width="{bar:.2f}" height="17" fill="{color}"{opacity}/>')
            if field == "complete_rate":
                label = f"{value:.0%}"
            elif field == "observed_seconds_mean" and float(row["complete_rate"]) < 1.0:
                label = f"{value:.3f} (完整 {row['completed']}/{row['rounds']})"
            else:
                label = f"{value:.3f}"
            parts.append(f'<text x="{left+bar+7:.2f}" y="{yy+13}" font-size="11">{escape(label)}</text>')
    parts.append(f'<text x="{left}" y="{height-10}" font-size="12">{escape(unit)}</text></g></svg>')
    path.write_text("\n".join(parts), encoding="utf-8")


def _safe_float(row, key, default=0.0):
    val = row.get(key, "")
    return float(val) if val not in ("", None) else default


def summarize(folder):
    folder = Path(folder)
    with (folder / "raw.csv").open(encoding="utf-8-sig", newline="") as file:
        rows = list(csv.DictReader(file))
    buckets = defaultdict(list)
    for row in rows:
        # 兼容旧实验：用已保存的文件检查项计算完整性，不拿 ACK 成功代替。
        if "file_complete" not in row:
            row["file_complete"] = str(row["bytes_equal"] == "True"
                                       and row["source_md5"] == row["received_md5"]
                                       and int(row["file_bytes"]) == int(row["received_bytes"]))
        buckets[(row["scenario"], row["mode"])].append(row)
    groups = []
    for (scenario, mode), entries in buckets.items():
        successful = [r for r in entries if r["success"] == "True"]
        completed = [r for r in entries if r["file_complete"] == "True"]
        elapsed = [float(r["elapsed_seconds"]) for r in entries]
        success_times = [float(r["elapsed_seconds"]) for r in successful]
        failure_times = [float(r["elapsed_seconds"]) for r in entries if r["success"] != "True"]
        ack_wait_ratios = [
            (_safe_float(r, "ack_wait_ratio") if "ack_wait_ratio" in r and r["ack_wait_ratio"] != ""
             else (float(r["ack_wait_seconds"]) / float(r["elapsed_seconds"]) if float(r["elapsed_seconds"]) > 0 else 0.0))
            for r in entries
        ]
        wire_bytes = [
            (_safe_float(r, "total_wire_bytes") if "total_wire_bytes" in r and r["total_wire_bytes"] != ""
             else _safe_float(r, "sent_bytes") + _safe_float(r, "ack_bytes"))
            for r in entries
        ]
        overhead_ratios = [
            (_safe_float(r, "overhead_ratio") if "overhead_ratio" in r and r["overhead_ratio"] != ""
             else ((wb - float(r["file_bytes"])) / float(r["file_bytes"]) if float(r["file_bytes"]) > 0 else 0.0))
            for r, wb in zip(entries, wire_bytes)
        ]
        rtt_vals = [float(r["rtt_mean_seconds"]) * 1000.0 for r in entries
                    if r.get("rtt_samples") not in ("", None, "0") and _safe_float(r, "rtt_samples") > 0]
        goodput_success = statistics.mean(float(r["goodput_bytes_per_second"]) for r in successful) if successful else ""
        groups.append(dict(scenario=scenario, mode=mode, rounds=len(entries),
                           completed=len(completed), complete_rate=len(completed)/len(entries),
                           successful=len(successful), success_rate=len(successful)/len(entries),
                           observed_seconds_mean=statistics.mean(elapsed),
                           observed_seconds_min=min(elapsed), observed_seconds_max=max(elapsed),
                           success_seconds_mean=statistics.mean(success_times) if success_times else "",
                           success_seconds_min=min(success_times) if success_times else "",
                           success_seconds_max=max(success_times) if success_times else "",
                           failure_seconds_mean=statistics.mean(failure_times) if failure_times else "",
                           failure_seconds_min=min(failure_times) if failure_times else "",
                           failure_seconds_max=max(failure_times) if failure_times else "",
                           retransmissions_mean=statistics.mean(float(r["retransmissions"]) for r in entries),
                           retransmitted_bytes_mean=statistics.mean(float(r["retransmitted_bytes"]) for r in entries),
                           ack_wait_seconds_mean=statistics.mean(float(r["ack_wait_seconds"]) for r in entries),
                           ack_wait_ratio_mean=statistics.mean(ack_wait_ratios),
                           total_wire_bytes_mean=statistics.mean(wire_bytes),
                           overhead_ratio_mean=statistics.mean(overhead_ratios),
                           rtt_mean_ms=statistics.mean(rtt_vals) if rtt_vals else "",
                           goodput_success_mean=goodput_success,
                           goodput_kibps_mean=(goodput_success / 1024.0) if goodput_success != "" else 0.0))
    if not groups:
        raise ValueError("raw.csv 没有数据")
    for group in groups:
        entries = buckets[(group["scenario"], group["mode"])]
        for metric in ("retransmissions", "retransmitted_bytes", "ack_wait_seconds"):
            values = [float(row[metric]) for row in entries]
            group[metric + "_min"] = min(values)
            group[metric + "_max"] = max(values)
    with (folder / "summary.csv").open("w", encoding="utf-8-sig", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=list(groups[0]))
        writer.writeheader()
        writer.writerows(groups)
    failure_fields = ["scenario", "mode", "case", "file_complete", "elapsed_seconds", "error"]
    with (folder / "failures.csv").open("w", encoding="utf-8-sig", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=failure_fields, extrasaction="ignore")
        writer.writeheader()
        for row in rows:
            if row["success"] != "True":
                failure = dict(row)
                if not failure.get("error"):
                    failure["error"] = ("接收文件未通过完整性检查" if row["file_complete"] != "True"
                                        else "文件完整但流程未成功；查看逐轮日志")
                writer.writerow(failure)
    chart(folder / "completeness.svg", groups, "complete_rate", "文件完整率", "长度、MD5、逐字节比较全部通过的轮数 / 总轮数；流程成功率另见 summary.csv")
    chart(folder / "duration.svg", groups, "observed_seconds_mean", "每轮观测时长（含失败轮次，浅色为完整率 0%）", "秒；裸 UDP 的短耗时不表示完整文件成功传输，成功传输均值见 summary.csv")
    chart(folder / "retries.svg", groups, "retransmissions_mean", "平均重传次数", "次；包括 START、DATA 和 FIN 的重传")
    chart(folder / "ack-wait.svg", groups, "ack_wait_seconds_mean", "平均等待确认时间", "秒；包括超时前的等待，裸 UDP 不等待 ACK")
    chart(folder / "goodput.svg", groups, "goodput_kibps_mean", "成功传输有效吞吐（Goodput）", "KiB/s；仅统计文件完整且流程成功的轮次，未成功组记为 0")
    lines = ["# 实测结果汇总", "", "数据由真实本机 UDP 收发自动生成；这是有限轮次实验，不是任意网络条件下的可靠性保证。", "",
             "| 条件 | 方案 | 文件完整轮数 | 流程成功轮数 | 成功传输均值/s | 观测时长范围/s | 平均重传次数 | 平均重传字节 | 平均等待ACK/s |",
             "|---|---|---:|---:|---:|---:|---:|---:|---:|"]
    for row in groups:
        success_time = f"{row['success_seconds_mean']:.3f}" if row["success_seconds_mean"] != "" else "—"
        lines.append(f"| {row['scenario']} | {row['mode']} | {row['completed']}/{row['rounds']} | "
                     f"{row['successful']}/{row['rounds']} | {success_time} | "
                     f"{row['observed_seconds_min']:.3f}–{row['observed_seconds_max']:.3f} | {row['retransmissions_mean']:.2f} | "
                     f"{row['retransmitted_bytes_mean']:.0f} | {row['ack_wait_seconds_mean']:.3f} |")
    lines += ["", "## 有效吞吐、开销比例与停等空闲占比", "",
              "| 条件 | 方案 | 有效吞吐(KiB/s) | 总应用层字节均值 | 额外流量开销比 | ACK等待占比 | 无歧义RTT均值(ms) |",
              "|---|---|---:|---:|---:|---:|---:|"]
    for row in groups:
        gp = f"{row['goodput_kibps_mean']:.2f}" if row["goodput_success_mean"] != "" else "—"
        rtt_text = f"{row['rtt_mean_ms']:.2f}" if row["rtt_mean_ms"] != "" else "—"
        lines.append(f"| {row['scenario']} | {row['mode']} | {gp} | "
                     f"{row['total_wire_bytes_mean']:.0f} | {row['overhead_ratio_mean']:.2%} | "
                     f"{row['ack_wait_ratio_mean']:.1%} | {rtt_text} |")
    lines += ["", "## 口径", "", "- 文件完整与流程成功分别统计：最终 ACK 全丢时，文件可能完整但发送流程失败。",
              "- `success_seconds_mean/min/max` 只含流程成功轮次；没有成功轮次时留空。",
              "- `failure_seconds_mean/min/max` 单独统计失败停止时间；逐轮耗时与原因见 [failures.csv](failures.csv)。",
              "- 重传次数、重传字节和 ACK 等待时间均保存均值、最小值与最大值。",
              "- 观测时长包括失败轮次，不能把失败的裸 UDP 耗时当作完整传输性能。",
              "- 总应用层字节包括首包/重传的 24 字节应用层头、负载以及接收端返回的 ACK 报文，不含 UDP/IP 头；额外流量开销比 = (总应用层字节 - 文件字节) / 文件字节。",
              "- 相同种子固定代理的随机决策流，但协议发送次数不同，逐包故障不必相同；操作系统调度也会影响时延。",
              "- raw.csv 是逐轮原始指标；每轮目录的 JSONL 保存实际收发、注入故障、超时与写入事件。", "",
              "## 图表", "", "![文件完整率](completeness.svg)", "", "![观测时长](duration.svg)", "",
              "![有效吞吐](goodput.svg)", "", "![重传](retries.svg)", "", "![等待](ack-wait.svg)"]
    (folder / "summary.md").write_text("\n".join(lines), encoding="utf-8")
    return groups


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    summarize(parser.parse_args().folder)
