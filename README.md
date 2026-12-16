# CheckpointHarness

**多轮编程任务的中断恢复与补丁验收** · Python 3.11+ · Linux · Git

假设第一轮已把单价改为 3 元，第二轮需要处理负数。模型在续跑时覆盖了第一轮的结果，还留下一个临时文件，随后异常退出。如何确认哪些改动能继续使用？测试已经跑完却丢失了响应，此时应该重试吗？

CheckpointHarness 在每轮执行前保存 Git 文件树，记录会话、任务和工作区的状态。会话恢复失败时先校验并恢复本轮起点，再用有长度限制的上下文启动新会话。独立的评审仓库负责应用补丁和运行测试。调用方能根据执行 ID 核实已有结果。

[实验与局限](docs/evaluation.md) · [恢复协议](docs/recovery.md) · [演示事件](docs/demo.jsonl)

## 一分钟演示

在仓库根目录运行。安装依赖后，演示和测试均可离线运行，无需模型密钥、Docker 或外部服务。请使用 Linux、Python 3.11 以上版本和 Git，测试环境是 Python 3.13。

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -e '.[test]'
checkpoint-harness demo --approve --trace demo.jsonl
```

程序在临时目录创建源仓库，用模拟 Codex 进程注入故障，实际执行 Git、独立 Python 断言和回执检查。输入 `y` 只会合入临时示例仓库，退出时清理。去掉 `--approve` 可跳过交互，默认保持源仓库不变。输出文件需使用新路径。

| 观察点 | 在事件中核对 |
| --- | --- |
| 第一轮成功 | 记录 `worker.finished` 的 tree |
| 第二轮只完成部分修改 | `worker.resume_failed` 标记结果未知，随后 `worker.checkpoint_restored` 的 tree 与第一轮一致 |
| 新会话继续 | 模拟进程检查第一轮乘法逻辑、旧文件残留和上下文，再添加负数保护 |
| 测试响应重复请求 | `review.reused` 报告测试启动一次 |
| 人工确认 | `delivery.accepted` 与 `review.passed` 的 tree 一致 |

## 架构

```mermaid
flowchart LR
  A[干净源仓库] -->|Git bundle| B[任务副本]
  C[历史轮次与当前要求] --> D[上下文构建]
  D --> E[加权调度]
  E --> F[Worker / Codex CLI]
  B <--> F
  F --> G[检查点与事件记录]
  G --> D
  F -->|累计补丁| H[独立评审仓库]
  A -->|同一基线| H
  H --> I[测试回执]
  I --> J{确认且版本一致}
  J -->|通过| K[快进合入]
  J -->|存疑| L[保留现场]
```

- [任务执行](checkpoint_harness/runner.py)保存轮次快照，优先复用模型会话。每轮分别产出增量补丁和累计补丁。
- [上下文管理](checkpoint_harness/context.py)按字符预算优先保留本轮要求和失败摘要，按累计补丁哈希筛选旧回答。
- [调度器](checkpoint_harness/scheduler.py)控制并发权重、同项目写互斥和重任务独占。调度范围是同一个 Worker。
- [测试与恢复](checkpoint_harness/review_runner.py)用执行 ID、命令、补丁和文件树核对回执。[交付](checkpoint_harness/delivery.py)在审批后重新核对源分支和待提交文件树。

## 在自己的仓库导出补丁

只在可信的本地项目上使用。真实调用需要独立安装 Codex CLI、配置模型服务并承担 API 费用。程序使用临时 CODEX_HOME，忽略个人 Codex 配置。可用环境变量 `CH_WORKER_CODEX_PROVIDER`、`CH_WORKER_CODEX_BASE_URL`、`CH_WORKER_CODEX_MODEL` 配置兼容 Responses 的 HTTPS 服务，密钥从进程环境中的 `OPENAI_API_KEY` 读取。不要将凭据写入仓库。

```bash
checkpoint-harness run /path/to/clean-repo \
  --prompt '修复 total 的单价计算，单价为 3' \
  --prompt '保留单价逻辑，将负数数量按零处理' \
  --verify verify.py --output /tmp/price-fix.patch
```

每个 `--prompt` 对应一轮。示例假定项目根目录已提交 `verify.py`，它会在独立副本用系统 Python 执行。若脚本也被修改或断言失败，程序拒绝导出。省略 `--verify` 会导出未经独立验收的补丁。真实任务命令只导出补丁，不会合入源仓库。可用 `git apply --check` 检查适用性。

**边界**　Git 副本隔离文件修改，不能限制任意代码的系统访问。请勿在这里运行不可信项目。Git 忽略文件、外部服务和进程副作用不在快照范围。CLI 使用临时目录，进程间恢复测试使用保留数据目录的 Worker。事件轨迹记录决策与状态变化，无法复现模型逐字输出。

## 本地验证

```bash
python -m pytest -q
python -m benchmarks.stress
python -m benchmarks.report benchmarks/sympy.jsonl
```

压力测试重新生成 324 组输入。报告命令对已保存的 SymPy 运行记录做配对统计，不发起模型请求。见[实验记录](docs/evaluation.md)。

如果本机无法启动 Codex 的工作区沙箱，即使 CLI 正常退出也可能没有修改。程序会拒绝空补丁。容器试跑使用单独的实验驱动，未包含在默认命令中。
