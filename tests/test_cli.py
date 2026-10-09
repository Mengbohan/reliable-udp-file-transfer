"""验证三个独立进程的命令行入口，而不只验证线程内调用。"""
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import unittest


class CliTests(unittest.TestCase):
    def test_three_process_transfer(self):
        root = Path(__file__).resolve().parents[1]
        with tempfile.TemporaryDirectory(prefix="rft-test-cli-", dir=root / "tests") as temp:
            temp = Path(temp)
            source, output = temp / "source.bin", temp / "output.bin"
            source.write_bytes(bytes(range(256)) * 8)
            processes = []
            env = dict(os.environ, PYTHONIOENCODING="utf-8")
            options = dict(cwd=root, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                           text=True, encoding="utf-8", env=env,
                           creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0)
            try:
                receiver = subprocess.Popen([sys.executable, "receiver.py", str(output),
                                              "--bind", "127.0.0.1:0", "--log", str(temp / "receiver.jsonl")], **options)
                processes.append(receiver)
                line = receiver.stdout.readline()
                port = re.search(r"'127.0.0.1', (\d+)", line)
                self.assertIsNotNone(port, line)
                channel = subprocess.Popen([sys.executable, "channel.py", "--bind", "127.0.0.1:0",
                                             "--receiver", f"127.0.0.1:{port[1]}", "--log", str(temp / "channel.jsonl")], **options)
                processes.append(channel)
                line = channel.stdout.readline()
                port = re.search(r"'127.0.0.1', (\d+)", line)
                self.assertIsNotNone(port, line)
                sent = subprocess.run([sys.executable, "sender.py", str(source), "--to", f"127.0.0.1:{port[1]}",
                                       "--rto", "0.03", "--retries", "3", "--log", str(temp / "sender.jsonl")],
                                      timeout=10, **options)
                self.assertEqual(sent.returncode, 0, sent.stderr + sent.stdout)
                self.assertTrue(json.loads(sent.stdout)["success"])
                receiver_output, receiver_error = receiver.communicate(timeout=6)
                self.assertEqual(receiver.returncode, 0, receiver_error)
                self.assertTrue(json.loads(receiver_output)["success"])
                self.assertEqual(source.read_bytes(), output.read_bytes())
            finally:
                for process in reversed(processes):
                    if process.poll() is None:
                        process.terminate()
                    process.communicate(timeout=5)


if __name__ == "__main__":
    unittest.main()
