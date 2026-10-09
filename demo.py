"""约十几秒的小文件演示；所有端口自动分配，不必手动开三个终端。"""
import csv
from datetime import datetime
from pathlib import Path

from channel import Link
from experiment import make_file, run_case
from summarize import summarize


def main():
    folder = Path(__file__).parent / "results" / ("demo-" + datetime.now().strftime("%Y%m%d-%H%M%S-%f"))
    folder.mkdir(parents=True)
    source = folder / "source.bin"
    make_file(source, 8192)
    print("演示配置：8 KiB 文件，数据方向丢包 30%，ACK 方向丢包 10%，RTO=100 ms。", flush=True)
    rows = []
    for mode in ["raw", "reliable"]:
        result = run_case(source, folder / mode, mode, Link(loss=0.3), Link(loss=0.1), seed=8, rto=0.1)
        rows.append(dict(scenario="demo", repeat=1, case=mode, **result))
        print(f"\n{mode}: 完整={result['file_complete']}，流程成功={result['success']}，耗时={result['elapsed_seconds']:.3f}s，"
              f"重传={result['retransmissions']}次", flush=True)
        print(f"源文件 MD5: {result['source_md5']}\n接收端 MD5: {result['received_md5']}", flush=True)
    with (folder / "raw.csv").open("w", encoding="utf-8-sig", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    summarize(folder)
    print(f"\n文件、日志、统计图保存在：{folder}")
    if not rows[1]["success"]:
        raise SystemExit("可靠传输失败，请查看事件日志")


if __name__ == "__main__":
    main()
