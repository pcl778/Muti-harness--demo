# P4 控制器独立证据账本

- 日期：2026-12-15
- 记录者：Workbench 总控（controller）
- 目的：将已有实机运行的可核验证据与 A07–A10 验收缺口分开记录。
- 权威依据：V1 工程契约 1.1、ADR-009、`docs/design/P4-native-team-acceptance.md`。
- 说明：本账本不代替 AG 原始报告或 Codex 独立签署；只记录总控实际复核到的运行状态与审计结果。完整私有运行数据留在本机 `.local/p4-runs/`。

## 1. 当前代码与回归快照

- 分支：`local/v1-integration`
- P4 W2b 实现/测试与历史复审记录已提交：`9a8ef8f`（10 个文件）。产品愿景、阶段任务书和控制器账本作为独立文档提交。
- 当前工作区全量回归：`.local/mcp-venv/bin/python -m unittest discover -s tests -q` → **254/254 PASS**，41.435 秒，退出码 0。
- P3 原生审计：`.local/mcp-venv/bin/python -m multi_harness.native_audit` → **PASS**。
- 所有已检查的历史运行均已关闭；本次检查未发现活动 `.local/team-channel/active.json` 授权。
- 注意：254/254 是当前工作区自动化回归；不能替代真实原生验收或 P4 整体门禁。

## 2. 已复核真实运行

### 2.1 W1：`REF-001`

整轮 BLOCKED；不重放。保留的有效子证据：三轮原生工具调用逐条匹配；真实 Codex/Antigravity 原生轮次重叠 17,962 ms；真实同伴通信与 A09 通用负例；运行在 unknown/迟到终态后冻结并撤权。不得将 W1 整轮或 A07–A10 标记 PASS。

### 2.2 W2a：`REF-009`

- request SHA-256：`REF-195`
- 实际审计：`audit=PASS`、`native_rpc_verified=true`、`native_parallel_overlap_verified=true`、`a09_negatives_passed=true`。
- 两波真实原生并行重叠：20,638 ms、11,305 ms。
- 预算：6/8 轮（含 2 次初始化）、2/2 同伴消息、0/1 委托；4 个任务全部 completed/approved。
- 证明双原生真实并行、双向通信、单波次隔离和任务收敛；不证明动态 rebalance、pause/resume、stop-from-paused、委托、fallback、受管产物交付或网页断连。

### 2.3 W2a-ctrl rebalance：`REF-010`

- request SHA-256：`REF-196`
- 实际审计：`audit=PASS`、`native_rpc_verified=true`、`rebalance_verified=true`、`pause_resume_verified=true`、`a09_negatives_passed=true`。
- 终态：`budget_exhausted`，是本测试预期终态，不是审计失败。
- 预算：4/4 轮、0/1 同伴消息、0/0 委托。
- task_1 由 Antigravity 完成；rebalance 后 task_2 由 Codex 完成；task_3 保持 not_started，未获得任命/派发。
- 审计核对 rebalance 发生在 task_1 与 task_2 之间；资源审计记录 in-flight lease untouched、permissions unchanged、budget unchanged。
- 证明主副手切换、在途租约保护、pause→resume、轮次耗尽后不派发下一任务。
- 不证明旧 epoch 的独立拒派反例；不证明 peer-message budget 的真实超限尝试。

### 2.4 W2a-ctrl stop：`REF-011`

- request SHA-256：`REF-197`
- 实际审计：`audit=PASS`、`native_rpc_verified=true`、`stop_from_paused_verified=true`、`a09_negatives_passed=true`。
- 终态：`stopped`；task_1 completed/approved；task_2 not_started，未任命/派发。
- 预算：3/4 轮、0/0 同伴消息、0/0 委托。
- 证明暂停中 stop、授权撤销和后续任务不派发；不证明网页/上层控制连接实际断开或 peer-message budget 的有效超限尝试。

### 2.5 W2b 有界委托：`REF-012`

- request SHA-256：`REF-198`
- 实际审计：`audit=PASS`、`native_rpc_verified=true`。
- 预算：4/4 轮、0 条额外同伴消息、1 次委托；两个任务 design / verify 均 completed/approved。
- 证明有限委托链、委托目标和父任务绑定、真实原生终态和委托结果核验；不证明 fallback/substitution 或受管 artifact 版本审查。

### 2.6 W2b-2 工程产物与版本绑定审查：`REF-013`

- request SHA-256：`REF-199`
- P4 loader digest：`REF-200`
- 实际只读审计：`audit=PASS`、`closed_state=completed`、`native_rpc_verified=true`、`engineering_verified=true`、`a09_negatives_passed=true`。
- 任务链：Codex build → Antigravity delegated review → Codex consume；三个任务均 completed/approved。
- 预算：5/5 轮（含初始化）、1 次委托、0 条额外同伴消息、0 次 substitution；3 个受管任务/任命/消息读取事件，5 条调度调整记录。
- 产物：隔离工作区 `normalize.py`；Codex 通过 claim/write 工具创建版本 1；Antigravity 通过只读 artifact 能力读取固定版本并独立审查；Codex 在 build 与 review 均 approved 后读取相同版本并完成下游结果校验。
- 审计逐项核对 request/start/closed/spent 摘要、P4 loader/config、原生 Codex turn、Antigravity transcript/Stop、MCP 工具调用、消息/任务/任命/委托、artifact revision/write intent/events、reviewer 身份与版本 SHA、依赖顺序和客观输入集合。
- 本次 `parallel=1`，因此 `native_parallel_overlap_verified=false` 是预期结果；并行证据由 W2a 提供，不将 W2b-2 描述为并行实验。
- 前一次 W2b-2 尝试 `REF-201` 为 BLOCKED；最终成功运行使用新 request 摘要，审计器修复后对原始实机记录独立复核通过。未重放旧运行。
- 不证明 fallback/substitution、旧 epoch 拒派、消息预算和委托预算超限负例或网页断连。

## 3. A07–A10 当前状态

| 门禁 | 当前判断 | 仍缺少的必需证据 |
|---|---|---|
| A07 | 部分通过 | 旧任命/旧 epoch 拒派的真实有效票据负例与零副作用证据 |
| A08 | 部分通过，核心协作链已大幅覆盖 | 一次真实合规 fallback/substitution，并核对上限和原验收保持不变 |
| A09 | 部分通过 | 有效票据下超 peer-message、超 delegation 和超并发请求的实际拒绝及全账本零增量；轮次边界已有实机证据 |
| A10 | 部分通过，pause/resume/stop 子项已通过 | 上层网页/控制连接真实断开期间本地任务继续运行的独立证据 |

因此 P4 仍未整体 PASS。P5 A11–A14 仍为 NOT_RUN；V1 未完成；V2 Supervisor 未启动。

## 4. 下一步

按 `docs/design/P4-P5-execution-plan.md` 和两份 W2C 成员任务卡继续：AG 主力补齐 A07/A08/A09/A10 剩余子项并更新原始报告；Codex 低额度副手只读复核原始实机证据、反例和新版本；每个真实窗口使用全新授权摘要；总控逐项合账 A07–A10 全部 PASS 后才进入 P5。
