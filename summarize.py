"""仅用标准库生成汇总 CSV、Markdown 和可缩放 SVG 图表。"""
import argparse
from collections import defaultdict
import csv
from html import escape
from pathlib import Path
import statistics


def chart(path, groups, field, title, unit):
    names = list(dict.fromkeys(row["scenario"] for row in groups))
    height = 110 + len(names) * 58
    width, left, plot_width = 1050, 200, 720
    maximum = max((float(row[field]) for row in groups), default=1) or 1
    if field == "complete_rate":
        maximum = 1
    parts = [f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" viewBox="0 0 {width} {height}">',
             '<rect width="100%" height="100%" fill="white"/>',
             '<g font-family="Arial,Microsoft YaHei,sans-serif" fill="#172033">',
             f'<text x="20" y="30" font-size="21">{escape(title)}</text>',
             '<rect x="650" y="15" width="14" height="14" fill="#cc7137"/>',
             '<text x="671" y="28" font-size="13">裸 UDP</text>',
             '<rect x="780" y="15" width="14" height="14" fill="#2868a9"/>',
             '<text x="801" y="28" font-size="13">可靠协议</text>']
    for tick in range(5):
        x = left + tick * plot_width / 4
        parts.append(f'<path d="M{x} 60 V{height-35}" stroke="#e1e5ea"/>')
        parts.append(f'<text x="{x}" y="55" text-anchor="middle" font-size="11">{maximum*tick/4:.2f}</text>')
    for i, name in enumerate(names):
        y = 85 + i * 58
        parts.append(f'<text x="185" y="{y+8}" text-anchor="end" font-size="13">{escape(name)}</text>')
        for j, mode in enumerate(["raw", "reliable"]):
            row = next((r for r in groups if r["scenario"] == name and r["mode"] == mode), None)
            if row is None:
                parts.append(f'<text x="{left}" y="{y+1+j*22}" font-size="11">未采集</text>')
                continue
            value = float(row[field])
            bar = value / maximum * plot_width
            yy = y - 12 + j * 22
            color = "#cc7137" if mode == "raw" else "#2868a9"
            parts.append(f'<rect x="{left}" y="{yy}" width="{bar:.2f}" height="17" fill="{color}"/>')
            label = f"{value:.0%}" if field == "complete_rate" else f"{value:.3f}"
            parts.append(f'<text x="{left+bar+7:.2f}" y="{yy+13}" font-size="11">{label}</text>')
    parts.append(f'<text x="{left}" y="{height-10}" font-size="12">{escape(unit)}</text></g></svg>')
    path.write_text("\n".join(parts), encoding="utf-8")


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
                           goodput_success_mean=statistics.mean(float(r["goodput_bytes_per_second"]) for r in successful) if successful else ""))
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
    chart(folder / "duration.svg", groups, "observed_seconds_mean", "每轮观测时长（含失败轮次）", "秒；裸 UDP 的短耗时不表示完整文件成功传输，成功传输均值见 summary.csv")
    chart(folder / "retries.svg", groups, "retransmissions_mean", "平均重传次数", "次；包括 START、DATA 和 FIN 的重传")
    chart(folder / "ack-wait.svg", groups, "ack_wait_seconds_mean", "平均等待确认时间", "秒；包括超时前的等待，裸 UDP 不等待 ACK")
    lines = ["# 实测结果汇总", "", "数据由真实本机 UDP 收发自动生成；这是有限轮次实验，不是任意网络条件下的可靠性保证。", "",
             "| 条件 | 方案 | 文件完整轮数 | 流程成功轮数 | 成功传输均值/s | 观测时长范围/s | 平均重传次数 | 平均重传字节 | 平均等待ACK/s |",
             "|---|---|---:|---:|---:|---:|---:|---:|---:|"]
    for row in groups:
        success_time = f"{row['success_seconds_mean']:.3f}" if row["success_seconds_mean"] != "" else "—"
        lines.append(f"| {row['scenario']} | {row['mode']} | {row['completed']}/{row['rounds']} | "
                     f"{row['successful']}/{row['rounds']} | {success_time} | "
                     f"{row['observed_seconds_min']:.3f}–{row['observed_seconds_max']:.3f} | {row['retransmissions_mean']:.2f} | "
                     f"{row['retransmitted_bytes_mean']:.0f} | {row['ack_wait_seconds_mean']:.3f} |")
    lines += ["", "## 口径", "", "- 文件完整与流程成功分别统计：最终 ACK 全丢时，文件可能完整但发送流程失败。",
              "- `success_seconds_mean/min/max` 只含流程成功轮次；没有成功轮次时留空。",
              "- `failure_seconds_mean/min/max` 单独统计失败停止时间；逐轮耗时与原因见 [failures.csv](failures.csv)。",
              "- 重传次数、重传字节和 ACK 等待时间均保存均值、最小值与最大值。",
              "- 观测时长包括失败轮次，不能把失败的裸 UDP 耗时当作完整传输性能。",
              "- 重传字节包括本项目应用层头和负载，不含 UDP/IP 头；ACK 字节另见 raw.csv。",
              "- 相同种子固定代理的随机决策流，但协议发送次数不同，逐包故障不必相同；操作系统调度也会影响时延。",
              "- raw.csv 是逐轮原始指标；每轮目录的 JSONL 保存实际收发、注入故障、超时与写入事件。", "",
              "## 图表", "", "![文件完整率](completeness.svg)", "", "![观测时长](duration.svg)", "", "![重传](retries.svg)", "", "![等待](ack-wait.svg)"]
    (folder / "summary.md").write_text("\n".join(lines), encoding="utf-8")
    return groups


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    summarize(parser.parse_args().folder)
