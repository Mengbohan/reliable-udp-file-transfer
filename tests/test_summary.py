"""检查文件完整率、确认成功率与失败耗时的统计口径。"""
import csv
from pathlib import Path
import tempfile
import unittest

from summarize import summarize


class SummaryTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="rft-test-summary-", dir=Path(__file__).parent)
        self.addCleanup(self.temp.cleanup)
        self.folder = Path(self.temp.name)

    def summarize_rows(self, rows):
        with (self.folder / "raw.csv").open("w", newline="", encoding="utf-8-sig") as file:
            writer = csv.DictWriter(file, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)
        return summarize(self.folder)

    def row(self, mode="reliable", success=True, complete=True, seconds=2):
        return dict(scenario="baseline", mode=mode, case=mode, success=success,
                    file_complete=complete, bytes_equal=complete, source_md5="same",
                    received_md5="same" if complete else "different", file_bytes=10,
                    received_bytes=10 if complete else 5, elapsed_seconds=seconds,
                    retransmissions=0, retransmitted_bytes=0, ack_wait_seconds=1,
                    goodput_bytes_per_second=5 if success else 0,
                    error="" if success else "最终确认超时")

    def test_complete_file_with_failed_confirmation_is_counted_separately(self):
        groups = self.summarize_rows([self.row(mode="raw"), self.row(),
                                     self.row(success=False, seconds=10)])
        reliable = next(row for row in groups if row["mode"] == "reliable")
        self.assertEqual(reliable["complete_rate"], 1)
        self.assertEqual(reliable["success_rate"], 0.5)
        self.assertEqual(reliable["success_seconds_mean"], 2)
        self.assertEqual(reliable["success_seconds_min"], 2)
        self.assertEqual(reliable["failure_seconds_mean"], 10)
        with (self.folder / "failures.csv").open(encoding="utf-8-sig", newline="") as file:
            failures = list(csv.DictReader(file))
        self.assertEqual(len(failures), 1)
        self.assertEqual(failures[0]["error"], "最终确认超时")

    def test_partial_experiment_with_only_one_mode_can_be_summarized(self):
        groups = self.summarize_rows([self.row(success=False, complete=False, seconds=10)])
        self.assertEqual(groups[0]["complete_rate"], 0)
        self.assertEqual(groups[0]["success_seconds_mean"], "")
        self.assertTrue((self.folder / "completeness.svg").exists())

    def test_historical_csv_uses_saved_file_checks(self):
        rows = [self.row(mode="raw"), self.row(success=False)]
        for row in rows:
            del row["file_complete"]
        groups = self.summarize_rows(rows)
        reliable = next(row for row in groups if row["mode"] == "reliable")
        self.assertEqual(reliable["complete_rate"], 1)
        self.assertEqual(reliable["success_rate"], 0)
