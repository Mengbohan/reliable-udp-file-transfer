# 弱网环境下的可靠文件传输工具

计算机网络与通信课程项目 · 计算机与网络2班第9组

组长：娄书睿；组员：李锦业、廖士文、孟柏含。

本项目在真实 UDP socket 上实现停等可靠文件传输。发送端、双向弱网代理、接收端可以独立启动，也可以由实验脚本自动启动。提供裸 UDP 对照、自动测试、逐轮原始数据和 SVG 图表。代码只用 Python 标准库，不需要 pip 安装依赖。

[报告要求逐项复核](docs/报告要求复核.md) · [v2升级改进详尽说明](docs/升级改进说明_v2.md) · [当前进度与实测结论](docs/当前进度.md) · [协议与实验说明](docs/协议与实验说明.md) · [成员上手与演示](docs/成员上手与演示.md)

接手整个项目请先阅读[项目交接文档](项目交接文档.md)与[v2升级改进详尽说明](docs/升级改进说明_v2.md)，其中汇总了项目目标、代码结构、v2 改进原理、新实测数据与四位成员分工要点。

- **GitHub 仓库**：https://github.com/loushurui93-art/reliable-udp-file-transfer
- **最初原版存档**：标签 `v1.0-initial`（分支 `v1-initial`，对应提交 `a9d307d`）
- **最新改进版**：`main` 分支 / 标签 `v2.0-improved`（[逐行代码对比](https://github.com/loushurui93-art/reliable-udp-file-transfer/compare/v1.0-initial...v2.0-improved)）

## 两台电脑通过Wi-Fi测试

两台电脑分别解压同一份双机运行包并安装Python 3.10或更新版本。接收电脑双击`双机测试-接收端.cmd`并保持窗口打开；发送电脑双击`双机测试-发送端.cmd`，输入接收电脑的Wi-Fi IPv4地址，其余选项直接回车，即自动进行5轮裸UDP/可靠传输对照。两端均自动保存日志、文件校验和汇总。

VS Code也已增加“双机：接收电脑”和“双机：发送电脑”两个F5配置。完整操作、防火墙排查、计时口径见[双机测试说明](双机测试说明.md)。旧的demo.py仍是本机软件代理演示。

## 在 VS Code 中运行

双击本目录的 `弱网可靠文件传输.code-workspace`，或在 VS Code 中打开整个项目文件夹。本机已创建 `.venv` 环境并安装官方 Python 和 Python Debugger 扩展。

1. 打开左侧“运行和调试”，选择 **一键弱网对照演示**，按 **F5**。
2. 在底部集成终端查看两种传输方案的完整性、耗时和重传次数。
3. 要跑测试，选择 **运行全部测试** 后按 F5；也可在左侧“测试”面板运行。
4. 要采集新数据，选择 **核心丢包实验（5轮）** 或 **完整实验矩阵（110轮）**。

也可按 `Ctrl+Shift+P`，执行“任务: 运行任务”，选择以“项目：”开头的任务。需要分别观察三个进程时，依次启动调试配置 **1 接收端**、**2 弱网代理**、**3 发送端**；示例输入为 `examples/sample.txt`，输出为 `results/manual/received.txt`。接收端配置会覆盖此前的这个演示输出，代理需要手动停止。

在另一台电脑使用时，安装 Python 3.10 或更新版本，先在项目终端运行 `python -m venv .venv`，再使用“Python: 选择解释器”选中 `.venv`。VS Code 会根据项目的扩展推荐安装 Python 支持。项目代码没有第三方运行依赖。

配置依据：[VS Code Python 调试说明](https://code.visualstudio.com/docs/python/debugging)和[任务说明](https://code.visualstudio.com/docs/debugtest/tasks)。

## 使用 Git 保存

项目已建立本地 Git 仓库，主分支为 `main`。提交身份仅在本仓库设置为 `娄书睿 <local@localhost>`。

修改后可以在 VS Code 左侧“源代码管理”中查看差异、暂存文件、填写提交说明并提交。也可在项目终端执行：

```powershell
git status
git add .
git commit -m "说明这次修改了什么"
git log --oneline
```

Git 保存源码、VS Code 配置、说明文档，以及 `results/20261009-full/`、`results/20261009-review/`、`results/20261210-full-v2/`、`results/20261210-rto-compare/` 与 `results/20261210-boundary/` 五批实验记录。`.venv`、Python 缓存、临时文件、一键演示输出和后续新实验目录已加入忽略规则。

如果要把一批后续实验数据纳入版本记录，先检查数据内容，再按需显式加入：

```powershell
git add -f results/你的实验目录
git commit -m "保存新一轮实验数据"
```

## 先运行一次

需要 Python 3.10 或更新版本。在这个文件夹打开 PowerShell：

```powershell
python --version
python demo.py
```

Windows 也可双击 `运行演示.cmd`。演示使用8 KiB固定二进制文件，数据方向丢包30%、ACK方向丢包10%。程序将显示两种方案的文件校验结果、耗时和重传次数，并把接收文件、日志、统计表和四张图保存到 `results/demo-日期时间/`。

演示的重传超时为100 ms，便于快速观察；正式实验为报告中约定的500 ms。请不要把两种配置的数据混在一起。

## 运行测试

```powershell
python -m unittest discover -s tests -v
```

测试在本机 `127.0.0.1` 上分配临时 UDP 端口，验证校验和、损坏检测、边界大小、双向丢包与损坏、结束 ACK 丢失、序号回绕后旧数据/旧 ACK、重试上限，以及裸 UDP 对照。测试生成的小文件位于 `tests/rft-test-*` 临时目录，结束时清理。

如果运行环境禁止回环 UDP，即使程序能绑定端口也可能收不到数据。此时应在正常本机终端运行，不能把被运行环境阻断的结果作为协议实验数据。

## 三个终端独立运行

先准备一个文件，例如把 `example.txt` 放在项目目录。依次运行以下命令。

终端1，接收端：

```powershell
python receiver.py received.txt --bind 127.0.0.1:9002 --log results/manual-receiver.jsonl
```

终端2，弱网代理：

```powershell
python channel.py --bind 127.0.0.1:9001 --receiver 127.0.0.1:9002 --data-loss 0.3 --ack-loss 0.1 --seed 8 --log results/manual-channel.jsonl
```

终端3，发送端：

```powershell
python sender.py example.txt --to 127.0.0.1:9001 --rto 0.5 --retries 20 --log results/manual-sender.jsonl
```

发送端成功时退出码为0，失败时为1。接收端成功后仍保留结束确认状态：使用默认发送参数时约12.5秒后退出，以处理最后一个 ACK 丢失造成的重传；代理需要用 Ctrl+C 结束。接收端默认不覆盖已有文件；要重跑，请换一个输出名，或明确加 `--overwrite`。失败时可能留下 `.part` 文件，供排查使用。

不经过代理的无损传输：启动接收端后，把发送端的 `--to` 改成 `127.0.0.1:9002`。

## 批量对照实验

```powershell
# 核心三档丢包实验（默认每种方案每档5轮、文件64 KiB）
python experiment.py --suite core

# 完整实验矩阵（11种条件 × 两种方案 × 5轮，共110轮）
python experiment.py --suite full --repeats 5 --size 65536 --rto 0.5

# RTO 四策略对照实验（固定 100/500/1000ms 与自适应 RTO，推荐 3～5 轮）
python experiment.py --suite rto --repeats 3 --size 65536

# 文件边界、512B/1024B 分块利用率与极限失败实验
python experiment.py --suite boundary --repeats 3

# 单独指定自适应 RTO 与自定义分块大小
python sender.py example.txt --to 127.0.0.1:9001 --adaptive-rto --block-size 512

# 双机连通性秒级诊断（先排查 TCP 9003 与入站 UDP）
python lan.py diagnose --host 192.168.1.20

# 可选扩展：RFC 1350 TFTP 512字节分块服务与收发
python tftp.py serve ./tftp_root --bind 127.0.0.1:6969
```

默认自动生成新的结果目录，不覆盖以前的实验。也可以指定一个尚不存在的目录：

```powershell
python experiment.py --suite full --out results/my-full-run
```

| 条件 | 数据方向 | ACK方向 |
|---|---|---|
| baseline | 无损 | 无损 |
| data_loss_10 / data_loss_30 | 丢包10% / 30% | 无损 |
| data_corrupt_10 / data_corrupt_30 | 损坏10% / 30% | 无损 |
| ack_loss_30 | 无损 | 丢包30% |
| ack_corrupt_30 | 无损 | 损坏30% |
| delay_20ms / delay_50ms | 固定延迟20 / 50 ms | 固定延迟20 / 50 ms |
| reorder | 20%报文额外延迟0～800 ms | 同左 |
| combined | 丢包10%、损坏10%、20%报文额外延迟0～800 ms | 同左 |

损坏概率是对“未丢弃报文”的条件概率。代理先丢弃，再损坏，再按时间队列转发。裸 UDP 没有 ACK，因此 ACK 方向的故障条件对它没有直接影响，这是对照实验的一部分。

## 结果在哪里

本次完整矩阵的初步实测保存在 `results/20261009-full/`，可直接阅读[结果汇总](results/20261009-full/summary.md)。采集期间还运行过项目自检，因此这批数据用于开发验证；期末性能定稿前应在稳定负载下按同一配置复跑。

复核版本的独立完整复跑保存在 `results/20261009-review/`，见[复核结果汇总](results/20261009-review/summary.md)。该次采集未同时运行项目测试；其他系统负载没有做专门隔离。两批记录独立保留，不混合求均值。

- `environment.json`：Python与系统版本、文件大小、超时、轮数、源文件MD5等；新实验还记录Python源码SHA-256。
- `raw.csv`：每轮指标，包含失败轮次、两个方向的实际故障数量。
- `summary.csv`、`summary.md`：按条件和方案汇总，成功耗时与失败轮次分开。
- `completeness.svg`、`duration.svg`、`retries.svg`、`ack-wait.svg`：浏览器可打开的矢量图。
- `failures.csv`：新汇总生成的失败轮次、停止时间和原因；成功/失败耗时的均值及范围分开保存。
- 每轮目录：`result.json`、接收文件、代理事件及发送/接收事件日志；最初开发数据的裸UDP组仅有代理日志。

`file_complete`表示文件长度、MD5和逐字节比较均通过；`success`还要求发送流程成功和代理排空。最终ACK全部丢失时，可能出现“文件完整=True、流程成功=False”，属于需要如实记录的结果。

重新从已有数据生成汇总和图表：

```powershell
python summarize.py results/20261009-review
```

**阅读耗时图时先看完整率。** 裸 UDP 在丢包时很快结束，并不表示完整文件传得更快。`success_seconds_mean` 仅统计成功轮次；耗时图明确标为“观测时长”，包括失败轮次。详细定义见 `docs/协议与实验说明.md`。

## 代码分工

| 文件 | 内容 | 对应分工 |
|---|---|---|
| `protocol.py`、`sender.py` | 报文、校验和、发送端停等与重传 | 李锦业 |
| `receiver.py` | 顺序写入、重复确认、最终校验 | 廖士文 |
| `channel.py` | 双向丢包、损坏、延迟队列与日志 | 孟柏含 |
| `raw_udp.py`、`experiment.py`、`summarize.py` | 对照、批量实验、指标与图表 | 娄书睿 |
| `tests/test_transfer.py` | 单元测试与真实UDP端到端测试 | 全组交叉检查 |

这些是开题报告中的拟定职责，不代表成员已经独立完成了相应模块。建议每位成员先运行并读懂自己负责的模块，再进行修改和讲解。

## 当前范围

已实现必做的停等可靠传输（含可选 RFC 6298 自适应 RTO + 指数退避 + Karn 采样）、双向弱网模拟（精确到毫秒级定时调度）、裸 UDP 对照、自动测试（36 项通过）和吞吐/开销统计，并增加可信局域网内的双机对照与 UDP 预检诊断入口，以及可选扩展 RFC 1350 TFTP 模块（`tftp.py`）。未实现滑动窗口、GUI、断点续传和加密。本程序面向课程实验，不提供身份认证、多用户并发或公网拥塞控制。
