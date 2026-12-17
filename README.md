# CheckpointHarness

**Run Codex tasks in the background, recover interrupted edits, and review the tested patch before merging.**

把编程任务交给后台进程，关闭终端后再回来检查。每个任务有自己的 Git 副本，可以逐轮追加要求、回滚最近一轮、在独立仓库跑测试。只有在终端明确确认后，才会将通过验收的版本合入本地源分支。

[快速体验](#quickstart) · [使用自己的项目](#usage) · [恢复协议](docs/recovery.md) · [实验结果](docs/evaluation.md)

![本地任务快照，第二轮修改中断，恢复第一轮文件树后重新编辑，通过独立测试](docs/review.png)

<a id="quickstart"></a>
## 快速体验

需要 Linux、Git、Python 3.11 或更高版本。下面的离线演示使用模拟 Codex 进程和真实 Git，无需 API 密钥或 Docker。示例任务只修改程序创建的练习仓库。

```bash
git clone https://github.com/jianminYa/CheckpointHarness.git
cd CheckpointHarness
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -e '.[test]'

id=$(checkpoint-harness submit --demo)
checkpoint-harness wait "$id"
checkpoint-harness verify "$id"
checkpoint-harness report --output /tmp/checkpoint-review.html
```

用浏览器打开输出的 HTML。左边筛选任务，中间查看执行轨迹，右边检查累计补丁和测试版本。报告是生成时的只读快照，重新生成请指定新文件名。报告包含任务标题和补丁片段，请留在本机。

**可以在轨迹里核对一次真实的文件恢复。** 第一轮将单价改为 3，第二轮处理负数。模拟进程在续跑时覆盖代码并写入临时文件，然后异常退出。Worker 还原并校验第一轮的文件树，用新会话重做第二轮。最后的补丁应同时保留乘 3 和负数保护。

```bash
checkpoint-harness trace "$id"
checkpoint-harness diff "$id"
checkpoint-harness rollback "$id"
checkpoint-harness diff "$id"          # 仅剩第一轮的改动
checkpoint-harness resume "$id"        # 重做刚才撤销的要求
checkpoint-harness wait "$id"
checkpoint-harness verify "$id"
checkpoint-harness accept "$id"        # 查看补丁后输入 yes 才会合入练习仓库
```

也可以运行 `checkpoint-harness demo --approve` 在临时目录体验同一流程。该命令额外模拟测试响应丢失，重发同一执行 ID 并检查只启动一次测试。退出后清理示例项目。

<a id="usage"></a>
## 使用自己的项目

真实任务需要独立安装 Codex CLI，并承担模型调用费用。请使用干净、可信、位于本地分支上的 Git 仓库。Worker 为每个任务设置专用的 `CODEX_HOME`，忽略个人 Codex 配置。使用兼容 Responses 的自定义模型服务时配置以下环境变量。

| 变量 | 用途 |
|---|---|
| `CH_WORKER_CODEX_PROVIDER` | 服务标识，例如 `team_model` |
| `CH_WORKER_CODEX_BASE_URL` | 提供商的 HTTPS API 根地址 |
| `CH_WORKER_CODEX_MODEL` | 提供商支持的模型名 |
| `OPENAI_API_KEY` | 由终端环境提供的 API 密钥，请勿放入提示词或提交到仓库 |

```bash
id=$(checkpoint-harness submit /path/to/repo '修复 CSV 导出时丢失表头的问题')
echo "$id"
checkpoint-harness list
```

提交后可以关闭终端。重新打开终端时激活同一个虚拟环境，重新配置模型环境变量，用 `list` 查出任务 ID。命令接受唯一的 ID 前缀。以下示例假定项目根目录中已有提交到 Git 的 `verify.py`。

```bash
checkpoint-harness wait "$id"
checkpoint-harness answer "$id"
checkpoint-harness resume "$id" '空数据也需要保留表头'
checkpoint-harness wait "$id"
checkpoint-harness verify "$id" verify.py
checkpoint-harness diff "$id"
checkpoint-harness accept "$id"
```

`verify` 在独立的评审仓库中用系统 Python 执行指定脚本。修改验收脚本、测试失败、基线漂移或回执不一致都会阻止交付。`accept` 需要明确输入 `yes`，只快进当前本地分支，永远不会自动 push。只需补丁时，可将 `diff` 重定向到源仓库外的新文件。未验收的 diff 也能查看。

### 中断后如何处理

| 观察到的状态 | 操作 |
|---|---|
| `queued` / `running` | 用 `status ID`、`trace ID` 或 `wait ID` 检查进度。等待命令超时不取消任务 |
| `ready` | 查看回答和补丁，再追加要求或独立验收 |
| `interrupted` | 查看 `status ID` 的 interrupted_action。排队中断用 `resume ID`。编辑中断需先确认旧进程已退出，再 `rollback ID` 和 `resume ID`。检查点不可用时保留现场，另建任务 |
| `failed` / `empty` | 核实模型和工作区配置。CLI 正常退出也可能没有改动。失败轮次具备有效检查点时，可回滚后续跑 |
| 验收中断 | `reconcile ID` 只核对落盘结果。若仍为 `unknown`，先人工检查，再决定是否用 `verify ID --retry` 显式创建新一次测试 |
| `test_failed` | 用 `status ID` 查看摘要，`resume ID '修复要求'` 后重新验收 |
| `verified` | 审核补丁后再决定是否 `accept`。回滚和新一轮编辑都会使原核验结果失效 |
| 合入中断 | 手动核对源分支、提交与 Git 树，不自动重试 |

### 使用边界

- 默认数据目录为 `~/.local/state/checkpoint-harness/jobs`，可用 `CH_HOME` 指定其他根目录。请选择源仓库外的私有目录。任务副本、会话、事件、补丁和测试记录会保留，完成审核后可自行归档。Git bundle 包含可达历史，大仓库需留意磁盘占用。
- 后台进程独立于终端。系统重启或登出时清理用户进程会打断执行。再次查询时，通过任务锁判断进程是否还在。当前版本不提供开机自启。相同数据目录下，同一路径项目的后台编辑串行，不同项目可以并行。
- Git 副本只能隔离代码改动。请勿在此运行不可信项目或测试。Git 忽略文件、外部服务和进程副作用不属于恢复范围。轨迹展示状态和决定，不能重现模型逐字输出。
- 本机 Codex 的工作区沙箱不可用时，真实 CLI 可能没有改动。离线演示不依赖该环境。详见[实验及限制](docs/evaluation.md)。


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

## 临时运行并导出补丁

```bash
checkpoint-harness run /path/to/clean-repo \
  --prompt '修复 total 的单价计算，单价为 3' \
  --prompt '保留单价逻辑，将负数数量按零处理' \
  --verify verify.py --output /tmp/price-fix.patch
```

每个 `--prompt` 对应一轮。示例假定项目根目录已提交 `verify.py`，它会在独立副本用系统 Python 执行。若脚本也被修改或断言失败，程序拒绝导出。省略 `--verify` 会导出未经独立验收的补丁。单次 run 命令只导出补丁，不会合入源仓库。可用 `git apply --check` 检查适用性。

## 本地验证

```bash
python -m pytest -q
python -m benchmarks.stress
python -m benchmarks.report benchmarks/sympy.jsonl
```

压力测试重新生成 324 组输入。报告命令对已保存的 SymPy 运行记录做配对统计，不发起模型请求。见[实验记录](docs/evaluation.md)。
