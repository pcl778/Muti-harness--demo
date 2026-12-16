# P4 双原生团队实机联调准备、恢复阻断修复与真实接线报告（AG-LEAD）

- 日期：2026-12-14
- 负责人：`AG-LEAD`
- 基线：`85608e3`（`local/v1-integration`，C07 已签署；源码基线 `4845d0e`）
- 依据：`docs/V1_ENGINEERING_CONTRACT.md`（契约 1.1）、`docs/decisions/ADR-001`–`ADR-009`、`docs/design/P4-native-team-acceptance.md`、`docs/research/P4-native-team-codex-review.md`

> **实机门禁与通信边界声明**：
> 1. 本轮严格遵循 `docs/design/P4-native-team-acceptance.md` 与 Codex 独立复验报告 `docs/research/P4-native-team-codex-review.md` 的阻断要求：**尚未启动任何新的真实原生模型轮次**，未复用已关闭授权。
> 2. **A07、A08、A09、A10 实机状态仍为 `NOT_RUN`**；本报告提供的 stdio + 替身原生集成测试仅证明控制平面、真实 MCP stdio 协议通道与本地恢复逻辑通过，绝不冒充实机验收通过。
> 3. 未修改 `.agents/mcp_config.json`、`.agents/hooks.json`、`.codex/config.toml`；配置摘要保持 `mcp_config.json=REF-015...`、`config.toml=REF-016...` 逐字节不变。

---

## 1. 对 `P4-native-team-codex-review.md` 3 项进程退出与并发恢复阻断的修复

针对 Codex 对 `4845d0e` 独立复验提出的 3 项崩溃与并发恢复阻断，已在 `orchestrator.py`、`local_service.py` 与 `tests/test_p4_orchestration.py` 完成根治：

1. **阻断 ①（`handoff_task(requeue=True)` 在 `handoff_assignment` 返回后 `os._exit(71)` 导致双账本分裂与旧终态覆盖）**：
   - **根因**：`handoff_assignment` 与 `p4_tasks` 更新分属不同事务；崩溃后 `cleanup_aborted_reservations` 未处理 `handoff_reserving`，且 `_sync_from_coord()` 用旧 `active_coord_msg_id` 的 `completed` 覆盖了预留态。
   - **修复**：新增持久化表 `p4_reservations` 与文件锁 `_ReservationLock`（进程崩溃时内核自动释放 `flock`）；`_sync_from_coord()` 跳过存在 `active`/`frozen` 预留或处于 `reserving`/`handoff_reserving`/`frozen` 的任务；`cleanup_aborted_reservations(prior_executor_fenced=True)` 对 `handoff` 按 `tw_assignments` 实际状态确定性恢复（已升代且未入队则同步新任命/代次并退还重排轮次；未升代则回退；无法判定则冻结为 `frozen`/`unknown` 且不退费）。
   - **验证**：`test_crash_recovery1_handoff_requeue_exit_after_handoff_assignment`（真实子进程 `os._exit(71)` + 连续两次 `run_wave(recover_fenced_host=True, should_stop=lambda: True)` 幂等恢复 + 无法判定冻结反例）。

2. **阻断 ②（`send_peer_message` 在 `assign_role` 返回后 `os._exit(71)` 残留 `tw_assignments` 孤儿任命）**：
   - **根因**：旧恢复逻辑只删 `p4_tasks(reserving)` 与退预算，未撤销 `tw_assignments` 中已写入但未入队的活跃任命，导致同 `message_id` 重试受阻。
   - **修复**：`cleanup_aborted_reservations`（以及 `propose_delegation` / `schedule_ready` 回滚路径）在确认 `coord_tasks` 无对应任务后，先调用 `team.revoke_assignment(..., prior_exited_verified=True)` 撤销孤儿任命，再原子标记 `p4_reservations='aborted'` 并退还预算。
   - **验证**：`test_crash_recovery2_peer_message_exit_after_assign_role_revokes_orphan_assignment`（子进程 `os._exit(71)` → 两次恢复 → 用同一 `message_id='peer_msg_1'` 重新发送、投递、读回执与完成）。

3. **阻断 ③（存活写者并发恢复竞态、幽灵入队与重复退款；`LocalTeamService` 重启路径对齐）**：
   - **根因**：旧恢复未排查存活写者；Stage 3 与异常回滚未以 `p4_reservations.status` 条件更新（`rowcount == 1`）作为单一消费守卫；`LocalTeamService` 重启分支未调用 `cleanup_aborted_reservations`。
   - **修复**：
     - `_ReservationLock` + `_is_reservation_writer_live` 在内存登记与非阻塞 `fcntl.flock` 双重检查写者存活，任意写者存活时 `cleanup_aborted_reservations` 立即 fail-closed 拒绝；
     - `send_peer_message`、`propose_delegation` 与 `handoff_task` 在 Stage 3 事务首条语句即执行 `UPDATE p4_reservations SET status='committed' ... WHERE status='active'`（`rowcount == 1`），回滚仅在 `UPDATE p4_reservations SET status='aborted' ... WHERE status='active'` 命中 `rowcount == 1` 时才退款/删占位/撤任命，彻底杜绝幽灵入队与重复退款；
     - `LocalTeamService.run(..., recover_fenced_host=True)` 在 `coord.restart` 前显式执行 `orch.cleanup_aborted_reservations(prior_executor_fenced=True)`，并将 `dispatch_state == 'frozen'` 纳入 `blocked_unknown` 停机检查。
   - **验证**：`test_crash_recovery3_live_writer_fenced_and_interleaved_abort_no_phantom_or_double_refund` 与 `test_crash_recovery4_local_service_recover_fenced_host_runs_reservation_cleanup`。

---

## 2. 真实 P4 接线架构与 P3 影响评估

| 模块 | 职责 | P3 影响与边界说明 |
| --- | --- | --- |
| `multi_harness/scheduling/p4_channel.py`（新增） | P4 `mh_team` 服务端受管入口：`resolve_p4_delivery` 按 `delivery_token` 绑定 `coord_tasks`/`coord_members`/`accepted-*.json`/`profiles.json`/`TeamOrchestrator`/`TeamWorkspace` 任命代次；`tool_list_workers`、`tool_get_message`、`tool_send_message` 经权限交集校验后直接调用 `orch.send_peer_message` 进入同一 P4 任务与预算账本。 | 不修改 P3 `discussion` 逻辑，支持同 Harness 多会话按票据精确路由并阻止跨 Harness 冒用。 |
| `multi_harness/project_mailbox.py`（最小修改） | `serve` 记录 `p4_source=p4_loader_digest()`；`_p4_grant()` 仅在 `.local/team-channel/active.json` 存在且 `mode=='p4'` 时分流至 `p4_channel.tool_*`，否则原样走 P3 `discussion` 路径。 | **P3 影响评估**：已重跑全部 P3 测试与 `multi_harness.native_audit`，全数通过；`.agents/` 与 `.codex/` 配置零改动。 |
| `multi_harness/scheduling/p4_live.py`（新增） | 受信有界 P4 实机运行、脱离父进程服务与只读审计入口：封装真实 Codex App Server（`StdioRpc` + `CodexAdapter` + `observe_native_permissions`）与 Antigravity Sidecar（`FileBridge` + `AntigravityAdapter` + `correlated_stop` + `observe_native_permissions`），整合 `LocalTeamService`、`run_a09_entry_negatives`、`rebalance`、`freeze` 与并行时间重叠 `audit_run`。 | 运行目录隔离在 `.local/p4-runs/<uuid>`，不触碰 P3 历史目录与证据。 |
| `multi_harness/scheduling/local_service.py`（扩展） | 保留 `status`/`control`/`run-detached-demo`；新增 `prepare-p4`/`run-p4`/`rebalance-p4`/`audit-p4`/`freeze-p4` CLI 转发至 `p4_live`。 | 向后兼容已有 `A10` 脱离进程测试。 |

---

## 3. 自动化验证结果与文件 SHA-256 绑定清单

| 验证命令 | Python 版本 | 退出码 | 结果摘要 |
| --- | --- | --- | --- |
| `.local/mcp-venv/bin/python -m unittest tests/test_p4_resource_scheduling.py tests/test_p4_orchestration.py tests/test_p4_live_integration.py -v` | 3.12.16 | `0` | **25/25 PASS**（7.690s，含 4 项 `os._exit(71)`/并发恢复测试与 2 项真实 stdio MCP + 替身并行重叠集成测试） |
| `python3 -m unittest tests/test_p4_resource_scheduling.py tests/test_p4_orchestration.py -v` | 3.9.6 | `0` | **23/23 PASS**（6.104s） |
| `.local/mcp-venv/bin/python -m unittest discover -s tests -q` | 3.12.16 | `0` | **230/230 PASS**（27.137s，0 failures，0 errors） |
| `.local/mcp-venv/bin/python -m multi_harness.native_audit` | 3.12.16 | `0` | `PASS: native history, receipts, tool calls and mailbox events` |
| `git diff 85608e3 -- .agents .codex` | — | `0` | 空输出（零配置改动）；`configured()` 哈希保持 `REF-015...`、`REF-016...` |

### 改动与新增文件 SHA-256 清单

| 文件路径 | SHA-256 |
| --- | --- |
| `multi_harness/scheduling/orchestrator.py` | `8901c3e9c78592a767f4538fcd03a0feee3ae4b0a465623fe2cdc6eeaaaaa1f6` |
| `multi_harness/scheduling/local_service.py` | `68485c64d4870bea434bad4905b412d1d4868a69d4bbf0dda5ea8010d69ca172` |
| `multi_harness/scheduling/p4_channel.py` | `6c6f05f50c03bebdc75aedd2b5b7832ae91cef08cf9e56d49f01d286f1b9f58e` |
| `multi_harness/scheduling/p4_live.py` | `ac8b55f5699b71fbce4fba6a5d2e0085b49ab7b39a4cf531840ef81b1b16c09e` |
| `multi_harness/project_mailbox.py` | `67afce8a32ed6cb192b68b8edc1f9cd643265455f753f03758df33febaaf4f63` |
| `tests/test_p4_orchestration.py` | `0fee34dc66bfc3208e37f4ccb1c8d85ba4ac401399efe456afcc6ddfc9d95290` |
| `tests/test_p4_live_integration.py` | `REF-225` |

- `loader_digest()`：`REF-226`
- `p4_loader_digest()`：`REF-227`

---

## 4. 待 Codex 定点复验与待批实机窗口摘要（A07–A10 当前仍 `NOT_RUN`）

### 4.1 给 `CODEX-SUPPORT` 的定点复验清单
请仅复核上述 7 个文件与对应的 3 项崩溃/并发恢复修复、P4 接线（`p4_channel` / `project_mailbox` / `p4_live` / `local_service`）及新增集成测试。

### 4.2 窗口 W1 待批精确计划摘要（3 工具零配置改动子集）
已通过 `.local/mcp-venv/bin/python -m multi_harness.scheduling.p4_live prepare` 生成待批运行请求（零模型调用）：
- **Run ID（脱敏前 12 位）**：`REF-228`
- **Approval SHA-256**：`REF-229`
- **预算上限（不继承旧窗口）**：`sessions=2`、`max_turns=8`（含初始化）、`max_peer_messages=4`、`max_delegates=1`、`max_seconds=300`、`parallel=2`、`retries=0`、`allowed_tools=["list_workers", "get_message", "send_message"]`、`model=native-default`、`codex_effort=low`。
- **不可硬控指标声明**：`provider_cost_usd=unobservable_manual_only`、`provider_tokens=unobservable_manual_only`。
- **实机前必须完成的前置条件**：
  1. Codex 对本版本定点复验 PASS；
  2. 操作者明确批准上述 W1 摘要及 `--approve-channel-tools`；
  3. 由于 `project_mailbox.py` 已更新，当前 `p4_loader_ready()` 为 `False`，需操作者重启/重载 Antigravity 的 `mh_team` MCP server，使运行中进程与最新 `p4_loader_digest()`（`REF-230`）一致。

### 4.3 窗口 W1 可覆盖范围与窗口 W2 最小补充授权提案
- **W1（3 工具子集）可实机验证**：双原生会话按角色/优先级派发、真实并行轮次重叠、`mh_team` 同伴消息读写与 `TeamOrchestrator` 账本入账、A09 限额/硬限制拒绝入口、脱离控制端子进程运行及 `pause/resume/stop` 控制。
- **W1 受限项（需在 W2 最小补充授权后实机验证）**：3 工具不含产物写入/独立读取与显式子任务委托工具；若需双原生模型自主在受管工作区写入互补模块并完成独立审阅与委托，建议 W2 仅在当前 3 工具基础上最小补充 `claim_artifact`、`write_artifact`、`read_artifact`（受限于隔离测试路径）及对应审批摘要。

---

## 5. 对 `633879e` 独立复验 5 项阻断的修复与最新待批 W1 摘要

针对 `docs/research/P4-native-team-codex-review.md` 对 `633879e` 复验指出的 5 项阻断缺陷，已完成全部修复与回归验证：

1. **阻断 ①（`detached` 批准前置校验与源码/加载器核对）**：在 `p4_live.py` 新增 `validate_run_request`，`main()` 在 `--detached` 启动 `subprocess.Popen` 之前与 `run_p4_session` 入口均强制校验 `--approve-channel-tools`、配置摘要、`_p4_sources()` 与 `p4_loader_digest()`，缺批准或发生漂移时零启动；`test_p4_live_runner_rejects_unapproved_detached_source_drift_and_counts_init_turns` 验证 `Popen` 零调用且篡改源码时零 `started.json`。
2. **阻断 ②（两次原生初始化计入共享轮次）**：`run_p4_session` 在调用 `bootstrap_ag`/`bootstrap_codex` 前核验 `max_turns >= 2`，并在 `install_goal` 后立即将 `INIT_TURNS = 2` 原子计入 `p4_budget_usage.turns_used`（W1 共 8 轮含初始化，之后最多 6 轮）；同测试验证 `max_turns=2` 时进入服务后 `turns_dispatched=0`、`state='budget_exhausted'`（同步修复 `local_service.py` 在 `turns_used >= max_turns` 时不因 `ready` 任务空转至超时）。
3. **阻断 ③（`LocalTeamService` 透传 `mailbox_instructions` 与逐字匹配）**：`LocalTeamService.__init__` 接收并向 `orch.run_wave` 透传 `mailbox_instructions`；`test_p4_live_runner_parallel_overlap_mailbox_instructions_and_strict_audit` 验证实际发送文本与 `dispatch-<rid>.json['exact_input']` 逐字相同，并在同一流程完成真实收信、发信与终态验证。
4. **阻断 ④（严禁零通信/零派发/缺原生证据通过验收与审计）**：`_default_accept` 强制核验 `coord_mailbox_events` 中对应 `read`/`send` 真实事件；`audit_run` 拒绝未完成/暂停状态、零通信事件、缺读回执或同伴请求、缺 A09 负例或无时间重叠的运行，并在 `skip_native_rpc=False` 时逐轮核验 Codex `thread/read`（`codex_calls`）与 AG `transcript.jsonl`/Stop（`ag_calls`），替身运行仅标 `PASS_SURROGATE`。
5. **阻断 ⑤（批准时限内同次运行 `pause`/`resume`/`stop`，停止后禁止重放）**：`run_p4_session` 在 `state='paused'` 时写入 `paused.json` 并将 `active.json` 移至 `paused-grant.json`（不写 `closed.json`）；仅当控制文件为 `resume` 且仍在批准时限内才允许同次运行恢复；终态（`completed`/`stopped` 等）写入 `closed.json` 并归档 `spent.json`，之后禁止重放；`test_p4_live_pause_resume_within_window_and_stop_forbids_replay` 全覆盖验证。

### 最新文件 SHA-256 与回归摘要（本轮仅变更以下 3 个文件，其余 4 个文件 SHA-256 与第 3 节一致）
- `multi_harness/scheduling/local_service.py`：`10651b24664338e5b024cf7ae024a11014616bd8bd04ce4f8d65e4876a6655db`
- `multi_harness/scheduling/p4_live.py`：`4f1d8105d9d71a93d6a1fe36728fd10cc9e3027d026be3edc34a35b6b45148c5`
- `tests/test_p4_live_integration.py`：`dbf5147c5012fde3169cbcb673711d47e53c022c2aedc062151914c9f0339cac`
- `loader_digest()`：`REF-226`
- `p4_loader_digest()`：`REF-234`
- 专项验证：`.local/mcp-venv/bin/python -m unittest tests/test_p4_resource_scheduling.py tests/test_p4_orchestration.py tests/test_p4_live_integration.py -v` **27/27 PASS**（8.592s，Python 3.12.16）；`python3 -m unittest tests/test_p4_resource_scheduling.py tests/test_p4_orchestration.py -v` **23/23 PASS**（6.254s，Python 3.9.6）。
- 全量回归：`.local/mcp-venv/bin/python -m unittest discover -s tests -q` **232/232 PASS**（28.502s，0 failures，0 errors）。
- `multi_harness.native_audit`：`PASS`；`git diff 85608e3 -- .agents .codex` 为空输出。

### 最新待批 W1 运行计划摘要（替换旧待批请求）
- **Run ID（脱敏前 12 位）**：`REF-235`
- **Approval SHA-256**：`REF-236`
- **预算上限（含 2 次初始化）**：`sessions=2`、`max_turns=8`（初始化占 2 轮，后续最多 6 轮）、`max_peer_messages=4`、`max_delegates=1`、`max_seconds=300`、`parallel=2`、`retries=0`、`allowed_tools=["list_workers", "get_message", "send_message"]`。
- **实机前前置条件**：`CODEX-SUPPORT` 对本修复提交定点复验 PASS + 操作者批准上述 W1 摘要及 `--approve-channel-tools` + 重载 Antigravity `mh_team` MCP server 使 `p4_loader_ready()` 为 `True`。

---

## 6. 对 `fc3b4e0` 复验 3 项反馈的修复与最新待批 W1 摘要

针对 Codex 对 `fc3b4e0` 复验提出的 3 项反馈，已完成全部修复与回归验证：

1. **反馈 ①（`ag_calls` 接口适配、真实核验分支、原生时间重叠与每次工具调用核对）**：
   - `make_live_ag_bindings` 同步写入 `run_dir/<rid>.json`（`{"request": ..., "prompt": ..., "time": ..., "offset": ..., "anchor": ...}`）与 `ag_calls` 完整对齐，并在 `terminal-<rid>.json` 记录 `native_receipt_at_ns` / `native_terminal_at_ns`；
   - 新增 `_verify_tool_calls_against_ledger`，在 `audit_run` 的原生核验分支（支持真实 RPC 及离线测试注入 `codex_thread_reader`/`ag_calls_reader`）中逐条核对每次 `get_message`/`list_workers`/`send_message` 调用参数、返回值与 `coord_mailbox_events`/`dispatch_attempts` 一致性；
   - 严格区分宿主调度重叠与原生时间重叠（`native_parallel_overlap_verified`），替身模式缺原生证据时 `parallel_overlap_verified=False` 且仅返回 `PASS_SURROGATE`。
2. **反馈 ②（`a09-negatives.json` 逐项语义校验与预算/实际账本一致性）**：
   - `run_a09_entry_negatives` 记录 `side_effect_free=True`（核验前后任务/事件/预算零变化）；
   - `audit_run` 按 `id` 精确检查 `a09_unverified_hard_limit`（`blocked=True`）、`a09_unverifiable_provider_metrics`（`observable=False, enforced=False`）与 `a09_p4_channel_invalid_token_rejected`（`blocked=True, side_effect_free=True`）；
   - `audit_run` 强制核对 `turns_used == expected_init + len(coord_tasks)`、`peer_messages_used == actual_peer_msgs == actual_sends`、`delegates_used == actual_delegates`，并在测试中复现篡改 `a09-negatives.json` 与篡改 `p4_budget_usage` 均被拒绝。
3. **反馈 ③（暂停状态下执行 `stop` 持久终止并撤销授权）**：
   - 新增 `apply_control_action`，`control --action stop` 在暂停态时持 `HostLock` 立即将 `paused-grant.json`/`active.json` 归档为 `spent.json`、删除 `paused.json` 并写入 `closed.json(state='stopped', stopped_from='paused')`；`validate_run_request` 同时拒绝 `closed.json` 或 `spent.json` 存在；
   - `test_p4_live_stop_while_paused_and_stop_after_resume_revoke_grants` 完整验证暂停中停止、恢复后再停止均持久撤销授权并拒绝后续 `resume`。

### 最新文件 SHA-256 与回归摘要（本轮仅变更以下 2 个文件）
- `multi_harness/scheduling/p4_live.py`：`f099be24270aaad2bad6789492be4f0694e82303a92a963eb61af9a0affeed30`
- `tests/test_p4_live_integration.py`：`b23443c2fd448f47fb7a34fb9cd374c6d30241a1f9692e4de236437b822226a8`
- `p4_loader_digest()`：`REF-239`
- 专项验证：`.local/mcp-venv/bin/python -m unittest tests/test_p4_resource_scheduling.py tests/test_p4_orchestration.py tests/test_p4_live_integration.py -v` **28/28 PASS**（7.918s，Python 3.12.16）。
- 全量回归：`.local/mcp-venv/bin/python -m unittest discover -s tests -q` — **233/233 PASS**。

### 最新待批 W1 运行计划摘要
- **Run ID（脱敏前 12 位）**：`REF-240`
- **Approval SHA-256**：`REF-241`
- **前置条件**：Codex 复验 PASS + 操作者批准上述 W1 摘要及 `--approve-channel-tools` + 重载 Antigravity `mh_team` MCP server。

---

## 7. 对 `8dc83e8` 复验 3 项反馈的修复与最新待批 W1 摘要

针对 Codex 对 `8dc83e8` 复验提出的 3 项反馈，已完成全部定点修复与回归验证（未启动 W1，未扩权）：

1. **反馈 ①（`local_service control` 入口对 P4 运行统一到 `apply_control_action`）**：
   - `multi_harness/scheduling/local_service.py` 的 `control` 分支自动识别 P4 运行目录（`request.json` 中 `schema == "p4_live_request_v1"` 或 `started.json` 中 `mode == "p4"`），统一委派至 `p4_live.apply_control_action(run_dir, ...)`，非 P4 / demo 库保持原有 `write_control` 行为；
   - `p4_live.py` 在 `started.json` 持久化 `channel_home`，`apply_control_action` 规范化 `run_dir = run_dir.resolve()` 并回退读取 `started.json['channel_home']`，确保经 `local_service.main(['control', '--db', str(db), '--action', 'stop', ...])` 暂停中停止时立即锁并归档 `paused-grant.json`/`active.json` 为 `spent.json`、删除 `paused.json`、写 `closed.json(state='stopped', stopped_from='paused')`，后续 `resume` + `run_p4_session` 强制拒绝；
   - `test_p4_live_stop_while_paused_and_stop_after_resume_revoke_grants` 新增 Case C 复验该入口并验证拒重放。
2. **反馈 ②（严禁本地轮询时间冒充原生并行证据；仅凭独立原生时间窗判定重叠）**：
   - 删除 `make_live_codex_bindings`、`make_live_ag_bindings` 与测试替身中从主机轮询时间写入的 `native_receipt_at_ns`/`native_terminal_at_ns`；
   - 新增 `_extract_codex_native_window`（读取 Codex `thread/read` 的 `turn.items[].startedAtMs/completedAtMs` 或 `turn.startedAt/completedAt`）与 `_extract_ag_native_window`（读取 Antigravity `transcript.jsonl` `USER_INPUT.created_at` 与 `ag-stop-events` Stop 事件 `observed_ns`）；
   - `audit_run` 将宿主派发窗口仅记作诊断字段 `host_dispatch_overlap_ms`；`skip_native_rpc=True` 离线替身强制输出 `native_parallel_overlap_verified=False`、`parallel_overlap_verified=False`、`native_parallel_overlap_ms=0.0`；开启原生校验分支时仅当独立原生时间窗存在正重叠才通过，串行或缺原生时间依据直接抛错阻断；测试覆盖重叠通过、串行拒绝、缺 AG 原生时间拒绝与替身不标 `True`。
3. **反馈 ③（`list_workers` 返回名单核验与真实 `TruncatedBody.matches(...)` 校验）**：
   - `_verify_tool_calls_against_ledger` 新增必选参数 `expected_peers`，逐条核对 `list_workers` 返回 `{"result": [...]}` 与授权同伴名单一致，且 `send_message` 的 `recipient` 必须属于已发现同伴；
   - 引入真实 `multi_harness.native_audit.TruncatedBody`，对 `isinstance(sent_body, TruncatedBody)` 强制要求 `session.harness == "antigravity" and sent_body.matches(msg["body"])`，彻底消除仅检查 `hasattr(matches)` 的漏洞；
   - `test_p4_live_runner_parallel_overlap_mailbox_instructions_and_strict_audit` 补齐 `list_workers` 返回 `['wrong_peer']` 拒绝、错前缀/错截断长度 `TruncatedBody` 拒绝、Codex 使用 `TruncatedBody` 拒绝及合法 AG `TruncatedBody` 通过正反例。

### 最新文件 SHA-256 与回归摘要（本轮仅变更以下 3 个代码/测试文件）
- `multi_harness/scheduling/local_service.py`：`a0de6debfbb1f1320defa96a7dc651fcf885cb86e01460ea8f0c5070f42665c6`
- `multi_harness/scheduling/p4_live.py`：`623286559a2dcf547628fb925a71c47e6f4c27f933ad5c9276d5da995d6ab15d`
- `tests/test_p4_live_integration.py`：`fb2669927f234ce0df6e38ab2a0c0a5c9abe1bce7a28524020bb1ec9f2b130d5`
- `loader_digest()`：`REF-226`
- `p4_loader_digest()`：`REF-245`
- 专项验证：`.local/mcp-venv/bin/python -m unittest tests/test_p4_resource_scheduling.py tests/test_p4_orchestration.py tests/test_p4_live_integration.py -v` **28/28 PASS**（8.199s，Python 3.12.16）；`python3 -m unittest tests/test_p4_resource_scheduling.py tests/test_p4_orchestration.py -v` **23/23 PASS**（6.144s，Python 3.9.6）。
- 全量回归：`.local/mcp-venv/bin/python -m unittest discover -s tests -q` **233/233 PASS**（30.240s，0 failures，0 errors）。
- `multi_harness.native_audit`：`PASS`；`git diff 85608e3 -- .agents .codex` 为空输出。

### 最新待批 W1 运行计划摘要（替换旧待批请求）
- **Run ID（脱敏前 12 位）**：`REF-001`
- **Approval SHA-256**：`REF-146`
- **预算上限（含 2 次初始化）**：`sessions=2`、`max_turns=8`（初始化占 2 轮，后续最多 6 轮）、`max_peer_messages=4`、`max_delegates=1`、`max_seconds=300`、`parallel=2`、`retries=0`、`allowed_tools=["list_workers", "get_message", "send_message"]`。
- **前置条件**：Codex 复验 PASS + 操作者批准上述 W1 摘要及 `--approve-channel-tools` + 重载 Antigravity `mh_team` MCP server。

---

## 8. W1（REF-001）实机联调证据、根因分析、A07–A10 覆盖矩阵与 W2 最小补充方案

### 8.1 W1 实机总结论
- **运行标识（脱敏）**：Run ID `REF-001`（版本 `861a98b`，Approval SHA-256 `REF-146`），以 `--approve-channel-tools --detached` 独立进程启动，总运行时长 `65.631s`。
- **最终状态**：`closed.json` 记录 `state="BLOCKED"`，整轮 `.local/mcp-venv/bin/python -m multi_harness.scheduling.p4_live audit --id REF-001` 按 fail-closed 退出码 `1`（`RuntimeError: run did not complete: BLOCKED`），**未通过整轮 P4 验收，不宣称 A07–A10 实机 PASS**。
- **已独立验证的真实价值**：虽然第 4 轮任务被单 wave 超时截断导致整轮 `BLOCKED`，但 W1 完整跑通并留下了**双原生初始化、真实并行时间重叠（`17,962.0 ms`）、跨平台 `mh_team` 真实读写与同伴互发消息、A09 实机入口负例、`--detached` 脱离运行以及 `BLOCKED` 瞬间撤权拦截**的不可伪造实机证据；活动授权 `active.json` 已立即归档为 `spent.json`，未产生残留权限。

### 8.2 已验证的脱敏实机证据表

| 轮次 / 对象 | Worker / Harness | Request ID（前12位） | 独立原生时间窗（相对启动 ms） | 已核验 MCP 工具序列（`mh_team`） | 账本事件 / 终态 |
| --- | --- | --- | --- | --- | --- |
| 初始化 × 2 | `antigravity` + `codex` | — | — | 无额外工具调用 | 计入 `turns_used=2`（`p4_adjustments` 记录 `ALLOW`） |
| 第 1 轮 `task_b__a1` | `codex` | `REF-144` | `[+15694.6, +35438.6]`（`durationMs=19799`） | `get_message -> list_workers -> send_message` | 读 `task_b__a1` + 发 `b_review_a1_72f9`；`codex_calls` 与账本逐条核验 PASS |
| 第 1 轮 `task_a__a1` | `antigravity` | `REF-143` | `[+17476.6, +48734.3]` | `get_message -> list_workers -> send_message` | 读 `task_a__a1` + 发 `review_req_mod_a_01`；`ag_calls` 与账本逐条核验 PASS |
| 第 2 轮 `review_req_mod_a_01` | `codex` | `REF-145` | `[+42605.6, +60388.6]`（`durationMs=17858`） | `get_message -> list_workers -> send_message` | 读 `review_req_mod_a_01` + 发 `b_feedback_REF-246_01`；`codex_calls` 与账本逐条核验 PASS |
| 第 2 轮 `b_review_a1_72f9`（截断） | `antigravity` | `REF-247` | 派发 `16.854s` 后宿主超时截断；AG Stop 事件 `REF-248` 晚 `10.47s`（`+76103.5 ms`）到达 | 已完成 `get_message` + `list_workers`；撤权 1s 后 `send_message` 被 `mh_team` 拒绝（`no active authorization`） | `RuntimeError: native terminal unresolved; no replay` -> `closed.json(BLOCKED)`，`active.json -> spent.json` |
| 第 3 轮 `b_feedback_REF-246_01` | `antigravity` | `REF-249` | 未派发（`pending`） | — | 因上轮 `BLOCKED` 终止而未启动 |

- **独立原生并行重叠**：Codex `task_b__a1` 与 AG `task_a__a1` 独立原生窗口重叠 **`17,962.0 ms`**（宿主派发窗口重叠 `19,883.934 ms`）；第二轮 Codex `review_req_mod_a_01` 与 AG 首轮继续重叠 `6,128.7 ms`。
- **预算与账本一致性**：`p4_budget_usage` 为 `turns_used=7`（含 2 轮初始化，`<= 8`）、`peer_messages_used=3`（`<= 4`）、`delegates_used=0`（`<= 1`）、`substitutions_used=0`；`coord_mailbox_events` 共 `7` 条（`4 read + 3 send`）；`tw_assignments` 共 `5` 条；`p4_tasks` 中 `task_a`/`task_b` 为 `exec=completed, comm=exchanged, acc=not_run`，`b_review_a1_72f9` 为 `exec=running, comm=read_verified, acc=not_run`，`review_req_mod_a_01` 为 `exec=running, comm=exchanged, acc=not_run`，`b_feedback_REF-246_01` 为 `exec=not_started, comm=idle, acc=not_run`。
- **A09 实机入口负例（`a09-negatives.json`）**：`a09_unverified_hard_limit`（`blocked=true`）、`a09_unverifiable_provider_metrics`（`observable=false, enforced=false`）、`a09_p4_channel_invalid_token_rejected`（`blocked=true, side_effect_free=true`）三项全通过。
- **基线与权限检查**：`.local/team-channel/active.json` 不存在、`spent.json` 已落盘；`multi_harness.native_audit` 输出 `PASS`；`git diff 85608e3 -- .agents .codex` 为空。

### 8.3 BLOCKED 精确根因定位
1. **单 wave 共享过短截止时间**：`local_service.py:284` 调用 `orch.run_wave(..., max_seconds=min(rem, task_seconds + 5), ...)`（默认 `task_seconds=45`，即单 wave 上限 `50s`），而 `orchestrator.py:1091` 将 `rt.run(max_seconds=effective_max, drain=True, ...)` 设为整个 wave 共享这 `50s` 的 `deadline`。首轮双路并行耗去 `~33s` 后，同一 wave 内继续 `drain` 第二轮同伴消息 `REF-247` 时仅剩 `16.854s`，触发 `runtime.py:187-202` 的 `native terminal unresolved; no replay`（尽管 `300s` 批准窗口尚余 `~234s`）。
2. **协议提示缺少往复收敛约束**：`p4_mailbox_instruction` 未明确“收到同伴复核请求并回复后，除非任务明确要求否则不再继续发起新消息”，导致双方在首轮各自互发后又连续往复（已发出 3 条同伴消息），不仅消耗轮次也放大了单 wave `drain=True` 的超时风险。

### 8.4 A07–A10 实机覆盖矩阵（对照 `docs/design/P4-native-team-acceptance.md`）

| 门禁 | W1 实机已覆盖子项 | W1 未覆盖 / 待 W2 实机补测项 |
| --- | --- | --- |
| **A07** | 真实双原生会话登记、AG 主力 / Codex 副手资源优先级分配、`tw_assignments` 角色与代际绑定 | 运行中波次间 `rebalance` 主副切换（不中断在途租约）、实机故障换岗/交接与旧代际拒派（当前仅离线单测覆盖） |
| **A08** | 独立原生时间窗并行重叠（`17,962.0 ms`）、真实 `mh_team` 读写与同伴消息交换、工具调用与账本逐条对齐 | 整轮 `completed` 与 `p4_live audit PASS`、实机有限委托（`delegate`）、局部不可行方案替代（`fallback`）、受管产物写入/读取与客观单测门禁 |
| **A09** | `a09-negatives.json` 三项实机入口负例、2 轮初始化计费与 `turns_used=7/8`、`peer_messages_used=3/4` 预算约束、不可观测供应商指标声明、撤权后 `send_message` 拦截无副作用 | 实机运行撞满 `max_turns` / `max_peer_messages` 边界后的拒绝与停止（当前仅离线单测覆盖） |
| **A10** | `--detached` 脱离控制端独立运行、`HostLock`、SQLite 持久化状态、失败即自动撤权归档 `spent.json` | 实机运行中的 `pause -> resume` 恢复及 `stop` 后禁重放（当前仅离线/替身测试覆盖） |

### 8.5 W2 最小修复与补充方案（待审批，未启动）
1. **代码最小修复项（需先修复、过单测并经 Codex 复验 PASS 后重载 AG `mh_team`）**：
   - 将 `orchestrator.run_wave` 的 `Runtime.run` 调整为波次单步派发（`drain=False` 或每波次后回到 `LocalTeamService` 循环做任务验收、`pause`/`stop`/`rebalance` 控制检查），并将实机默认 `task_seconds / lease_seconds` 提升至 `110 / 150`（对齐 P3 实机基线），使每轮原生调用享有独立完整观测窗口。
   - 在 `p4_mailbox_instruction` 补充收敛条款：仅在主任务需要请求复核时发一次同伴消息；处理入站同伴消息时完成复核结论即可，不再循环追问，防止多轮往复耗尽预算。
2. **W2 分阶段最小实机预算建议**：
   - **W2a（主链路闭环 + A07/A10 实机控制）**：沿用现有只读 3 工具（`list_workers` / `get_message` / `send_message`，**不扩权**），预算上限 `sessions=2, max_turns=8, max_peer_messages=2, max_delegates=1, max_seconds=300, parallel=2, retries=0`。目标：达成整轮 `completed` 与 `p4_live audit PASS`；在波次间实机触发一次 `rebalance` 验证主副切换不影响在途任务，以及一次 `pause -> resume` 验证控制平面接管。
   - **W2b（若总控要求实机补齐 A08 委托与产物写入门禁）**：需另行审批最小受管写入/读取工具扩展及隔离产物路径，单次小预算验证 1 次有限委托 + 依赖任务按验收版本派发 + 客观单测门禁。

### 8.6 供 Codex 独立审查的只读核验命令
```bash
# 1. 复核整轮 fail-closed 审计（预期退出码 1，报 run did not complete: BLOCKED）
.local/mcp-venv/bin/python -m multi_harness.scheduling.p4_live audit --id REF-001

# 2. 复核活动授权已清除且 P3 基线与配置未受影响
test ! -e .local/team-channel/active.json && test -f .local/p4-runs/REF-001/spent.json
.local/mcp-venv/bin/python -m multi_harness.native_audit
git diff 85608e3 -- .agents .codex
```
另可通过只读打开 `.local/p4-runs/REF-001/runtime.sqlite`（`?mode=ro`）配合 `Codex` `thread/read` 与 `ag_calls` / `_extract_codex_native_window` / `_extract_ag_native_window` 独立复核已完结 3 轮（`REF-144`、`REF-143`、`REF-145`）的逐条工具调用及 `17,962.0 ms` 原生并行重叠。

---

## 9. W2 最小代码修复、回归验证与待复验 W2a 规格摘要

依据总控决定（[P4-W1-controller-review-and-W2-decision.md](P4-W1-controller-review-and-W2-decision.md)），已完成波次调度、独立观察窗口与同伴通信收敛的最小代码修复与全面回归（未重放 W1，未提前生成 `request.json` 或启动 W2 实机，未扩权）。

### 9.1 修复明细
1. **`multi_harness/runtime.py`**：
   - `Runtime._lane(..., allowed=None)` 与 `Runtime.run(..., allowed_tasks=None)` 新增向后兼容的受限波次任务集合过滤；`allowed_tasks=None` 时既有行为 100% 不变；当传入 `allowed_tasks` 时，仅允许派发本波次选中的 `message_id`（不误领波次外新到达的同伴消息），同时保留全部 lane 的 `phase='unknown'` 冻结检查。
2. **`multi_harness/scheduling/orchestrator.py`**：
   - `TeamOrchestrator.__init__` 新增轮转游标 `_wave_cursor`；`run_wave(..., single_wave=False)` 支持 `single_wave=True`：按 `_wave_cursor` 公平轮转扫描活跃 lane，每 lane 最多选取 1 条最老 `pending` 任务（总数不超过 `parallel`），以 `allowed_tasks=frozenset(selected)` 提交给 `Runtime`；同时保护 `0 < eff_task_seconds < lease_seconds`。
3. **`multi_harness/scheduling/local_service.py`**：
   - `LocalTeamService.run` 传入 `single_wave=True`，每波次结束立即交回控制平面执行验收、`pause`/`stop`/`rebalance` 检查与替换；修正临界剩余时间 `rem <= 0` 直接返回 `window_elapsed` 并保护 `eff_task_seconds < lease_seconds`。
4. **`multi_harness/scheduling/p4_live.py`**：
   - 新增实机基线常量 `LIVE_TASK_SECONDS = 110`、`LIVE_LEASE_SECONDS = 150` 并作为 `run_p4_session` 默认参数透传给 `LocalTeamService.run`（总预算上限仍受 `max_seconds=300` 及绝对 `deadline_ns` 硬约束）。
   - 更新 `p4_mailbox_instruction`：明确仅在宿主分配目标明确要求时发一次同伴请求；处理入站同伴消息时完成复核即收敛回复，不再循环追问（确定性预算/轮次/消息硬限制保持不变）。
5. **回归测试新增（`tests/test_p4_orchestration.py`、`tests/test_p4_live_integration.py`）**：
   - `test_w2_single_wave_parallel_and_independent_observation_windows`：验证 `Barrier(2)` 真实并行、Wave 1 耗时不吞掉 Wave 2 同伴消息的独立观察窗口且 Wave 1 完成即先验收。
   - `test_w2_single_wave_fairness_critical_deadline_freeze_and_late_receipt`：验证 `parallel=1` 轮转公平性、临界超时冻结为 `unknown` / `blocked_unknown`、无重复派发及拒绝迟到回执。
   - `test_w2_live_single_wave_controls_convergence_and_budget_exhaustion`：验证 `110s/150s` 默认值、波次间 `rebalance`、`max_peer_messages` 撞满预算确定性拒绝（零副作用）与收敛指令。

### 9.2 变更文件 SHA-256 与回归结果
- `multi_harness/runtime.py`：`fca821c833e887b5917f2a8c0d618b6eee001d35c0f37a6bbf87cb2f5340b0af`
- `multi_harness/scheduling/orchestrator.py`：`53cc63c3418c7e6f02a9fc8d340e103a35841625077fc09eb9629fed9ff6db29`
- `multi_harness/scheduling/local_service.py`：`30a3f573c7c28c30156e352056560a580909de46357f0a23f30df2e9233e70d4`
- `multi_harness/scheduling/p4_live.py`：`929b3250f8223d12f225d944750774810ee8d897daf3a8aba8dca0613c54ee9b`
- `tests/test_p4_orchestration.py`：`0d2359fb4c0d6deeda1dcc1a92e069d771a1cf7a932310f9c8bb2ed7562ec932`
- `tests/test_p4_live_integration.py`：`912b581536090cf8c0eae6779df75c72d40c0cc423563b9f5ba4a8ef4559da40`
- `loader_digest()`：`REF-255`
- `p4_loader_digest()`：`REF-256`
- 专项验证（Python 3.12.16）：`.local/mcp-venv/bin/python -m unittest tests/test_runtime.py tests/test_admission.py tests/test_p4_resource_scheduling.py tests/test_p4_orchestration.py tests/test_p4_live_integration.py -v` — **70/70 PASS**（14.961s）。
- 系统 Python 兼容性（Python 3.9.6）：`python3 -m unittest tests/test_runtime.py tests/test_p4_resource_scheduling.py tests/test_p4_orchestration.py -v` — **36/36 PASS**（12.093s）。
- 全量回归（Python 3.12.16）：`.local/mcp-venv/bin/python -m unittest discover -s tests -q` — **236/236 PASS**（31.605s）。
- P3 回归与配置冻结：`.local/mcp-venv/bin/python -m multi_harness.native_audit` — **PASS**；`git diff 85608e3 -- .agents .codex` — 空输出；`.local/team-channel/active.json` 不存在。

### 9.3 待 Codex 复验后生成的 W2a 规格摘要（本轮未生成 `request.json`）
- **拟定边界**：`sessions=2`、`max_turns=8`（含 2 轮初始化）、`max_peer_messages=2`、`max_delegates=1`、`max_seconds=300`、`parallel=2`、`retries=0`、`allowed_tools=["list_workers", "get_message", "send_message"]`（不扩权）。
- **前置条件**：`CODEX-SUPPORT` 对 W1（`REF-001`）与本次 W2 修复提交独立复验 PASS 后，再生成 W2a `request.json`、重载 AG `mh_team` 并呈报操作者审批。

---

## 10. 对 `e64613c` 复验 2 项阻断的定点修复与回归验证

针对 `CODEX-SUPPORT` 对 `e64613c` 复验提出的 2 项调度/观察窗口阻断，已完成定点修复与全量回归验证（未启动或生成 W2a，未修改 W1 或扩权）：

1. **阻断 ①（暂停禁止新提交，但保留已提交在途轮次在其有效窗口内取终态）**：
   - `multi_harness/runtime.py`：`Runtime.run` 与 `Runtime._lane` 新增 `stop_new_submit` 回调；当 `stop_new_submit()` 为真时，禁止新任务提交、并在未提交前（`phase='leased'`）将租约退回 `'pending'` 返回 `stopped_before_submit`，同时在所有在途任务完成后立即退出 `drain`；
   - `multi_harness/scheduling/orchestrator.py`：移除 `_ready`、`_abort_unsubmitted_lease` 与 `_wrapped_observe` 中误触发全局 `rt.request_stop()` 的 `_trigger_halt()` 调用，改为通过 `stop_new_submit` 传入停止/暂停/截止检查，不再中断另一端已提交的在途轮次；
   - `test_w2_pause_preserves_in_flight_turns_and_blocks_new_submit_on_resume_no_duplicate` 复现并验证通过：同步后 `task_a` 写 `pause` 并返回 `completed`，在途 `task_b` 继续取到 `completed`，服务返回 `paused`，恢复后 `task_int` 完成且无重复派发。
2. **阻断 ②（`observe` 返回时校验任务/租约/波次及绝对截止时限，超时保留证据并冻结不重放）**：
   - `multi_harness/runtime.py`：`Runtime._lane` 在 `observe(l, r)` 返回非空 `proof` 后、`c.finish` 前显式校验 `time.monotonic() >= end or time.time_ns() >= l.until_ns`；若越界则先向 `coord_observations` 写入 `late_terminal_ignored` 保留证据，再跳出循环触发 `native terminal unresolved; no replay` 与 `observer_stopped`，冻结任务等待恢复为 `unknown`，严禁改写为 `completed` 或重放；
   - `test_w2_observe_blocking_past_task_or_wave_deadline_freezes_without_replay` 复现并验证通过：覆盖双方同步阻塞 `1.18s > task_seconds=1` 冻结及恢复 `blocked_unknown`，以及单波次 `0.25s`、`observe` 阻塞 `0.4s` 越界拒绝与证据保留。

### 最新变更文件 SHA-256 与回归摘要（本轮仅变更以下 3 个代码/测试文件）
- `multi_harness/runtime.py`：`04085d301085409d1d07701f6ce39da484cce8502fe3bff779b5a07cc8a250a7`
- `multi_harness/scheduling/orchestrator.py`：`b782fac22aef40a853fe8b877c4341126f29ac3c42b0a9024396ecade129e038`
- `tests/test_p4_orchestration.py`：`3b9db51c85beec60aa67350973f82afa1e3c48ad3ffbdc037811275d30c903da`
- `loader_digest()`：`REF-260`
- `p4_loader_digest()`：`REF-261`
- 专项验证（Python 3.12.16）：`.local/mcp-venv/bin/python -m unittest tests/test_runtime.py tests/test_admission.py tests/test_p4_resource_scheduling.py tests/test_p4_orchestration.py tests/test_p4_live_integration.py -v` — **72/72 PASS**（17.531s）。
- 系统 Python 兼容性（Python 3.9.6）：`python3 -m unittest tests/test_runtime.py tests/test_p4_resource_scheduling.py tests/test_p4_orchestration.py -v` — **38/38 PASS**（14.089s）。
- 全量回归（Python 3.12.16）：`.local/mcp-venv/bin/python -m unittest discover -s tests -q` — **238/238 PASS**（33.062s）。
- P3 回归与配置冻结：`.local/mcp-venv/bin/python -m multi_harness.native_audit` — **PASS**；`git diff 85608e3 -- .agents .codex` — 空输出；`.local/team-channel/active.json` 不存在。

---

## 11. 对 `c596e21` 复验 2 项同范围反例的定点修复与回归验证

针对 `CODEX-SUPPORT` 对 `c596e21` 复验提出的 2 项同范围反例，已完成定点修复与定向回归（未生成或启动 W2a，未修改 W1 或扩权）：

1. **反例 ①（`CorrelatedStop` 迟到证据记录，不访问或伪造 `native_turn_id`）**：
   - `multi_harness/runtime.py`：`Runtime._lane` 记录 `late_terminal_ignored` 时按实际类型分支处理——仅当存在 `native_turn_id`/`source`（`TerminalEvidence`）时记录这两项；当存在 `event_id`/`input_sha256`（`CorrelatedStop`）时仅记录 `event_id` 与 `input_sha256`，绝不访问或伪造 `native_turn_id`。
2. **反例 ②（选组耗时后重算 `remaining_deadline` 与 `Runtime` 绝对截止 `deadline_ns` 校验）**：
   - `multi_harness/scheduling/orchestrator.py`：`TeamOrchestrator.run_wave` 在 `make_lanes()` 与 `single_wave` 选组之后、构造 `Runtime` 之前重新计算 `remaining_deadline` 与 `effective_max`，并将 `deadline_ns=self.plan.budget.deadline_ns` 传入 `Runtime.run`；
   - `multi_harness/runtime.py`：`Runtime.run` 与 `Runtime._lane` 新增可选 `deadline_ns`；`_lane` 观察窗口与返回校验同时核对 `time.time_ns() >= deadline_ns`，既在项目绝对截止到期时拒绝迟到完成并冻结，又保留暂停（未到期）时在途轮次的正常完成能力。
3. **新增定点测试（`tests/test_p4_orchestration.py`）**：
   - `test_w2_late_correlated_stop_and_project_absolute_deadline_after_make_lanes`：分别覆盖 `CorrelatedStop` 阻塞 `1.18s > task_seconds=1` 记录 `event_id`/`input_sha256`（无 `native_turn_id`）且零完成，以及 `deadline_ns=+650ms`、`make_lanes` 耗时 `0.30s` + `observe` 耗时 `0.47s` 越过绝对截止时拒绝完成并冻结。

### 最新变更文件 SHA-256 与定点回归摘要（本轮仅变更以下 3 个代码/测试文件）
- `multi_harness/runtime.py`：`eef37f123b96abe12e8904de1f4173407bc956d636f081a5d6c7c9f14fd6e768`
- `multi_harness/scheduling/orchestrator.py`：`4d26177342cbe7cd37c3d909d7ded033aa244e8c61d37edd27a160ba7846008a`
- `tests/test_p4_orchestration.py`：`9e5ec5618bc63510e0a9ba50ee58e7e2bd5149f250f5ec61891371201ac9a1bb`
- `loader_digest()`：`REF-264`
- `p4_loader_digest()`：`REF-265`
- 定向验证（Python 3.12.16）：`.local/mcp-venv/bin/python -m unittest tests/test_runtime.py tests/test_p4_resource_scheduling.py tests/test_p4_orchestration.py tests/test_p4_live_integration.py -v` — **45/45 PASS**（19.027s）。
- 系统 Python 兼容性（Python 3.9.6）：`python3 -m unittest tests/test_runtime.py tests/test_p4_resource_scheduling.py tests/test_p4_orchestration.py -v` — **39/39 PASS**（16.401s）。
- P3 回归与配置冻结：`.local/mcp-venv/bin/python -m multi_harness.native_audit` — **PASS**；`git diff 85608e3 -- .agents .codex` — 空输出；`.local/team-channel/active.json` 不存在。

---

## 12. 对 `a7a104a` 复验服务截止保留问题的最小修复与定点验证

针对 `CODEX-SUPPORT` 对 `a7a104a` 复验指出的“服务截止（`max_seconds`）在选组后重新起算”问题，已完成最小修复与定点 W2 验证（未启动或生成 W2a，未修改 W1 或扩权）：

1. **服务原始单调时钟截止保留（`multi_harness/scheduling/orchestrator.py`）**：
   - `TeamOrchestrator.run_wave` 在进入时即锚定 `wave_end_mono = time.monotonic() + float(max_seconds)`；
   - 在 `make_lanes()` 与 `single_wave` 选组之后、构造 `Runtime` 之前计算 `remaining_wave = wave_end_mono - time.monotonic()`，并取 `effective_max = min(remaining_wave, remaining_deadline)`（若 `<= 0` 直接返回 `0`），从而将选组耗时从服务窗口中扣除；同时保留 `pause` 在途观察不中断。
2. **定点回归补充（`tests/test_p4_orchestration.py`）**：
   - 在 `test_w2_late_correlated_stop_and_project_absolute_deadline_after_make_lanes` 新增场景 3：项目 `deadline_ns=+30s`、`LocalTeamService.run(max_seconds=0.65, lease_seconds=2, task_seconds=1, poll_seconds=0.02)`、`make_lanes` 耗时 `0.30s`、首次 `observe` 同步各睡 `0.47s`，验证越过服务原始截止时拒绝完成、保留 `late_terminal_ignored` / `observer_stopped` 并冻结。

### 最新变更文件 SHA-256 与定点验证
- `multi_harness/scheduling/orchestrator.py`：`394b78950a320da3ca38aabdd9edef6e948a7d985341d6aa273980071ee786b9`
- `tests/test_p4_orchestration.py`：`c90fd0c25f9764dd2b5e221d37b755f026d6494a4919a04e83b44eb1378dc1dc`
- `p4_loader_digest()`：`REF-268`
- 定点 W2 用例（6 项）：**6/6 PASS**（7.923s，Python 3.12.16）。`.local/team-channel/active.json` 不存在。

---

## 13. W2a（REF-009）双原生实机联调闭环证据与 A07–A10 更新矩阵

### 13.1 W2a 实机总结论
- **运行标识（脱敏）**：Run ID `REF-009`（源码版本 `d2ba1b8`，Approval SHA-256 `REF-195`），在重启 Antigravity 并核验 `p4_loader_ready() == True` 后以 `--approve-channel-tools --detached` 独立进程启动，总运行时长 `167.806s`（严格位于 `300s` 批准窗口内）。
- **整轮全量原生审计结果**：`.local/mcp-venv/bin/python -m multi_harness.scheduling.p4_live audit --id REF-009` 退出码 **`0`**，输出 **`"audit": "PASS"`**、`"closed_state": "completed"`、`"native_rpc_verified": true`、`"native_parallel_overlap_verified": true`、`"a09_negatives_passed": true`。
- **关键里程碑**：这是首个完整跑通并达到整轮 `audit=PASS` 的双原生（Antigravity 主力 + Codex 副手）P4 独立团队实机闭环——2 个波次均呈现真实的跨端并行重叠，且第 2 波次双方在完成入站复核后自然收敛、零乒乓往复、全部 4 项任务 `completed` & `approved`、活动授权已自动归档为 `spent.json` 且重放被拒。**但不提前宣布 P4（A07–A10）全部通过**：本轮未实机触发的波次间控制操作与 W2b 必需项如下文如实记录。

### 13.2 已通过原生审计的脱敏实机证据表

| 波次 / 任务 | Worker / Harness | Request ID（前12位） | 独立原生时间窗（相对启动 ms） | 已核验 MCP 工具序列（`mh_team`） | 账本事件 / 验收状态 |
| --- | --- | --- | --- | --- | --- |
| 初始化 × 2 | `antigravity` + `codex` | — | — | 无额外工具调用 | `turns_used` 初始计入 2（`p4_adjustments` 记录 `ALLOW`） |
| Wave 1 · `task_a__a1` | `antigravity` | `REF-269` | `[+122341.2, +149726.4]` | `get_message -> list_workers -> send_message` | 读 `task_a__a1`（`REF-270`）+ 发 `p4_w2a_mod_a_review_1`（`REF-271`）；`completed / approved` |
| Wave 1 · `task_b__a1` | `codex` | `REF-272` | `[+124077.2, +144715.2]` | `get_message -> list_workers -> send_message` | 读 `task_b__a1`（`REF-273`）+ 发 `b_review_REF-272`（`REF-274`）；`completed / approved` |
| Wave 2 · `b_review_REF-272` | `antigravity` | `REF-275` | `[+150341.2, +167783.8]` | `get_message` | 读 `b_review_REF-272`（`REF-274`），入站复核后收敛；`completed / approved` |
| Wave 2 · `p4_w2a_mod_a_review_1` | `codex` | `REF-276` | `[+150378.2, +161683.2]` | `get_message` | 读 `p4_w2a_mod_a_review_1`（`REF-271`），入站复核后收敛；`completed / approved` |

- **双波次真实原生并行重叠（非宿主轮询）**：
  - Wave 1（`task_a__a1` ↔ `task_b__a1`）：独立原生重叠 **`20,638.0 ms`**（宿主派发重叠 `24,199.53 ms`）；
  - Wave 2（`b_review_REF-272` ↔ `p4_w2a_mod_a_review_1`）：独立原生重叠 **`11,305.0 ms`**；
  - 单波次隔离验证：Codex 在 `+144715.2 ms` 结束 `task_b__a1` 后未抢跑 Wave 2，而是待 Wave 1 于 `+149726.4 ms` 全部结束并交回 `LocalTeamService` 验收后，才于 `+150341.2 ms` 同步启动 Wave 2。
- **预算、事件与授权核验**：
  - `waves=2`、`turns_dispatched=4`、`turns_used=6/8`（含 2 次初始化）、`peer_messages_used=2/2`、`delegates_used=0/1`、`substitutions_used=0/1`；
  - `coord_mailbox_events=6`（4 read + 2 send），`tw_assignments=4`，`p4_adjustments=1`；
  - `a09_negatives_passed=true`；`.local/team-channel/active.json` 已清除、`spent.json` 与 `closed.json` 已落盘；
  - 只读重放检查：`validate_run_request(run_dir, approval, approve_channel_tools=True)` 抛出 `RuntimeError: run already finalized; replay forbidden`（零启动、零副作用）；
  - P3 回归 `.local/mcp-venv/bin/python -m multi_harness.native_audit` 输出 **`PASS`**；`git diff 85608e3 -- .agents .codex` 为空。

### 13.3 更新后的 A07–A10 实机覆盖矩阵（诚实区分已覆盖与未覆盖）

| 门禁 | 截至 W2a 实机已覆盖证据 | 仍未在实机覆盖的剩余项（不提前宣称 PASS） |
| --- | --- | --- |
| **A07** | W1 + W2a 实机双原生登记、AG 主力 / Codex 副手资源感知调度、角色/代际绑定与整轮 `approved` | 实机运行中波次间 `rebalance` 主副手切换（本次 W2a 2 个波次在初始化后 ~45s 内自动完成，未及在波次间写入 `rebalance`）、实机安全换岗与旧代次拒派（离线单测已覆盖，待后续小窗口或 W2b 实机补测） |
| **A08** | W2a 整轮 `completed` + `p4_live audit PASS`、两波次独立原生并行重叠（`20.64s` 与 `11.31s`）、单波次隔离交回与真实 `mh_team` 双向通信收敛闭环 | W2b 必需项：实机有限委托（`delegate`）、依赖任务按已验收版本派发、局部不可行方案替代（`fallback`）、隔离受管产物写入/读取与客观测试/独立审查门禁（需独立工具与路径审批） |
| **A09** | W2a `a09_negatives_passed=true`（未知硬限制阻断、不可观测供应商指标声明、非法 token 零副作用拒绝）、`turns_used=6/8` 与 `peer_messages_used=2/2` 准确计费、W1 撤权后 `send_message` 实机拒绝 | 实机运行中主动撞满 `max_peer_messages` / `max_turns` 边界后的拒绝证据（离线与真实 stdio 测试已覆盖，W2a 中双方发满 `2/2` 后收敛未发第 3 条） |
| **A10** | W2a `--detached` 脱离控制端独立跑完 2 波次并落盘 `service-status.json` / `closed.json` / `spent.json`、已终态禁重放校验通过 | 实机运行中的 `pause -> resume` 恢复与暂停中 `stop` 撤权（本次 W2a 2 波次自动快速闭环未触发运行中暂停；离线/替身与本地服务控制入口已全覆盖，可在独立小窗口或 W2b 实机补测） |

### 13.4 供 Codex 独立证据复核的只读命令
```bash
.local/mcp-venv/bin/python -m multi_harness.scheduling.p4_live audit --id REF-009
test ! -e .local/team-channel/active.json && test -f .local/p4-runs/REF-009/spent.json
.local/mcp-venv/bin/python -m multi_harness.native_audit
git diff 85608e3 -- .agents .codex
```
说明：未重放 W1（`REF-001` 原状态保持不变），未修改任何代码或配置，不提前宣布 P4 全部通过；请 `CODEX-SUPPORT` 对 W2a（`REF-009`）实机证据进行独立只读复核，之后由总控决定是否先补一个针对运行中 `rebalance`/`pause->resume`/`budget_exhausted` 的只读小窗口，或直接设计 W2b（受管产物/委托/测试门禁）最小审批方案。

---

## 14. W2a 剩余控制能力最小实机补测方案、Codex 协商复验与待批授权摘要

### 14.1 与 `CODEX-SUPPORT` 协商及定点复验结论
- **实际通信路径**：项目原生 `StdioRpc([codex_executable(), "app-server"])` 独立只读协商线程（`effort="low"`，`REF-214` 前缀；非 `mh_team` 通道验收；未修改任何仓库文件或配置）。
- **方案协商结果（请求摘要 `REF-277`）**：`CODEX-SUPPORT` **同意**采用互斥双极小只读控制窗口（`W2a-ctrl-1` + `W2a-ctrl-2`）与 3 文件最小扩展边界，并明确三项必须审计要点：
  1. 在途切换不打断当前任务，恢复后按新主手实际派发；
  2. 有效票据精确命中对应预算拒绝，计数零增量、零重试；
  3. 暂停期间无新派发，停止后撤权、归档、恢复及重放均被拒。
- **定点复验结果（针对 commit `a5197cf65a942318f2576a730dbef9ae8a7a79b2`）**：
  - **静态核验 PASS**：3 份变更文件 SHA-256、`loader_digest()`、`p4_loader_digest()`、两份待批 `request.json`（摘要、预算、三工具、源码与加载器摘要）均核对一致，两目录均仅含 `request.json`，`.local/team-channel/active.json` 不存在。
  - **动态复验受沙箱边界限制（如实报告）**：Codex 沙箱内 `p4_live audit --id REF-009 --skip-native-rpc` 返回 `PASS_SURROGATE`（历史账本兼容性通过）；`test_w2a_ctrl` 因沙箱禁止 `ps`（`process_start()`）受阻，完整原生 RPC 审计因沙箱禁止嵌套 `app-server` 报 `native event stream closed`。上述两项均已在主控非沙箱环境完整实跑通过。

### 14.2 最小代码扩展、文件 SHA-256 与回归结果
- **变更文件与完整 SHA-256（commit `a5197cf65a942318f2576a730dbef9ae8a7a79b2`）**：
  - `multi_harness/native_audit.py`：`c17f4baef0e9be854e4c887285bdee0bcbf4f53d58d05d2a9df4ce08823f3826`（新增可选 `allowed_send_errors` 精确匹配预期预算拒绝，`default` 行为 100% 不变）
  - `multi_harness/scheduling/p4_live.py`：`01e3e589f46ece859937fe6921eeff108a3f4fcc2bcedb5ec8467e1d58798805`（新增 `control_rebalance` / `control_stop` profile、`control-events.jsonl` 控制时间轴与分 profile 审计，`default` 行为 100% 不变）
  - `tests/test_p4_live_integration.py`：`df9f83a38b2610d08c9cb0cce782a697e86bf0b207117db5bf767d9414d0429b`（新增 `test_w2a_ctrl_rebalance_pause_resume_and_turn_budget_rejection` 与 `test_w2a_ctrl_stop_from_paused_peer_budget_rejection_and_no_replay` 及反例）
- **加载器摘要**：
  - `loader_digest()`：`REF-281`
  - `p4_loader_digest()`：`REF-282`
- **主控环境自动化回归与历史审计（全部退出 0）**：
  - P4 专项回归（`test_p4_live_integration` + `test_p4_orchestration` + `test_p4_resource_scheduling`）：**36/36 PASS**（16.413s）
  - 全量回归（`unittest discover -s tests -q`）：**241/241 PASS**（36.266s）
  - W2a 历史实机复跑（`p4_live audit --id REF-009`）：**`audit=PASS`**（`native_rpc_verified=true`、`native_parallel_overlap_ms=20638.0`）
  - P3 原生审计（`multi_harness.native_audit`）：**PASS**
  - 配置冻结与活动授权：`git diff 85608e3 -- .agents .codex` 为空；`.local/team-channel/active.json` 不存在。

### 14.3 待批新运行计划与精确授权摘要（尚未启动任何实机）
复用 W2a（`REF-009`）已通过的双波并行重叠与正常双向通信证据，不再重复并行通信；两窗口均沿用既有 3 个 `mh_team` 工具（`get_message`、`list_workers`、`send_message`），不扩权，总计仅消耗 **AG 4 轮 + Codex 3 轮（`low` effort）**：

| 窗口 | Run ID（前12位） | Profile | 完整 Approval SHA-256 | 预算与工具范围 | 覆盖门禁 |
| --- | --- | --- | --- | --- | --- |
| **W2a-ctrl-1** | `REF-283` | `control_rebalance` | `REF-284` | `sessions=2`, `max_turns=4`（2 init + `task_1` + `task_2`）, `max_peer_messages=1`, `max_delegates=0`, `parallel=1`, `max_seconds=300`, `retries=0`, 3 个 `mh_team` 工具 | A07 运行中 `rebalance(lead=codex, support=antigravity)` 切换、A10 `pause -> resume`、A09 有效票据超轮次拒绝（`turn budget exhausted`）及 `task_3` 拒派 |
| **W2a-ctrl-2** | `REF-285` | `control_stop` | `REF-286` | `sessions=2`, `max_turns=4`（2 init + `task_1`）, `max_peer_messages=0`, `max_delegates=0`, `parallel=1`, `max_seconds=300`, `retries=0`, 3 个 `mh_team` 工具 | A09 有效票据超消息拒绝（`peer message budget exhausted`）、A10 暂停中 `stop` 撤权归档与禁重放（Codex 0 业务轮） |

- **启动前置条件（缺一不可）**：
  1. 当前 `p4_loader_ready() == False`（因 `p4_live.py` 与 `native_audit.py` 已更新），须由操作者重载/重启 Antigravity `mh_team` MCP server 使新 `p4_loader_digest()` 就绪；
  2. 由操作者显式批准上述两份精确 `Approval SHA-256` 与 `--approve-channel-tools`，逐个顺序启动并独立审计（不共用、不继承旧授权）。

### 14.4 W2b 后续方案准备要点（草案轮廓，待 W2a-ctrl 补测及独立审查 PASS 后与 Codex 共同固化）
1. **真实受管工程产物与最小读写工具**：在独立隔离的受管工作区子目录（如 `.local/p4-w2b-workspace/<run_id>/`）下，新增并单独审批最小受管产物工具集（`claim_artifact` / `write_artifact` / `read_artifact` / 独立审查记录），严禁裸写仓库源码；保持“产物工具本身不等于显式委托接口”。
2. **显式有限委托与依赖派发（A08）**：暴露受管 `delegate_task` 边界（受 `max_delegates`、`max_hops=2`、子范围收敛与父任务绑定约束），构造“根任务产生产物 → 客观单测与独立审查 `approved` → 依赖任务仅在已验收版本就绪后派发”的最小闭环。
3. **局部不可行方案替代与实机换岗（A07 / A08）**：在任务规格中预置受控失败的主方案与合规替代 `LocalApproach`（`substitutions_used <= 1`），并补齐实机安全换岗与旧代次（stale epoch）拒派证据。
4. **客观测试与独立审查门禁**：通过确定性 `unittest` 验证集成模块产物并绑定 `test_evidence_sha256`，由非作者端执行独立只读审查，随后交由 `CODEX-SUPPORT` 独立签署与总控合账 A07–A10，全绿后再进入 P5。

---

## 15. P4-W2C 剩余门禁增量实现、Codex 阻断修复与待批实机窗口摘要（2026-12-15）

### 15.1 已复核历史实机运行补录（截至 `099efc4`，均已保持向后兼容 `audit=PASS`）
| 窗口 | Run ID（前12位） | Profile | 终态 | 预算用量（轮/消息/委托/替代） | 实机已核验子项 |
| --- | --- | --- | --- | --- | --- |
| **W2a-ctrl-1** | `REF-010` | `control_rebalance` | `budget_exhausted` | `4/0/0/0` | 运行中 `rebalance(lead=codex)`、在途租约保留、`pause -> resume`、轮次耗尽后 `task_3` 拒派、`turn budget exhausted` |
| **W2a-ctrl-2** | `REF-011` | `control_stop` | `stopped`（`stopped_from=paused`） | `3/0/0/0` | 暂停中 `stop` 撤权归档、禁重放、`peer message budget exhausted` |
| **W2b** | `REF-012` | `bounded_delegation` | `completed` | `4/0/1/0` | 有限委托链 `design -> verify`、委托范围收敛、父任务与修订绑定 |
| **W2b-2** | `REF-013` | `engineering_review` | `completed` | `5/0/1/0` | 隔离工作区 `normalize.py` v1、Codex `claim/write`、AG 独立只读 `read_artifact` 审查、Codex 批准后 `consume` |

### 15.2 W2C-1 至 W2C-4 增量实现与 Codex 阻断修复
1. **`multi_harness/scheduling/orchestrator.py`（A09 全局并发槽硬守卫）**：
   - 新增 `active_concurrency_count()` 与 `require_concurrency_slot()`；在 `make_lanes`（`_ready` 与 `_prepare`）及 `run_wave(single_wave=True)` 强制拦截超 `parallel` 派发，拒绝时零数据库写入、零预算扣减、零租约变动、零原生调用。
2. **`multi_harness/scheduling/p4_channel.py`（A07 旧代次精准拒派 & A09 通道快照）**：
   - `resolve_p4_delivery` 对被取代的历史 attempt 明确抛出 `PermissionError("stale assignment or superseded delivery")`；
   - 新增 `_channel_ledger_snapshot` 与 `_append_rejection_audit`，在 `tool_send_message` 命中 `peer message budget exhausted` / `turn budget exhausted` 时落盘 `a09-budget-rejections.jsonl`（含 `before`/`after` 全账本快照与 `delta_zero=True`）；
   - `tool_artifact` 支持 `engineering_fallback`，并在 `claim_artifact`/`write_artifact` 校验 `approach_index == 1`。
3. **`multi_harness/scheduling/p4_engineering.py`（A08 局部不可行方案替代与独立批准时刻）**：
   - 保留 `engineering_review` 100% 向后兼容；新增 `FALLBACK_PROFILE = "engineering_fallback"`、`fallback_plan`、`validate_fallback_request`、`record_primary_infeasible`、`audit_fallback_revision` 与 `audit_fallback_calls`；
   - `accept_reader` 追加写入 `acceptance-events.jsonl` 记录 `build`、`review` 与 `consume` 各自独立批准时间戳，严格证明 `consume` 派发不早于独立批准。
4. **`multi_harness/scheduling/p4_live.py`（W2C-1~4 Profile、断连观察器与共用审计强化）**：
   - 新增 6 个受控 profile：`control_handoff_epoch`（W2C-1）、`engineering_fallback`（W2C-2）、`a09_peer_budget`（W2C-3a）、`a09_delegate_budget`（W2C-3b）、`a09_concurrency_budget`（W2C-3c）、`detached_disconnect`（W2C-4）；
   - 新增 `_DisconnectObserver`（一次性本地 `127.0.0.1` SSE 状态页，禁用浏览器自动重连，随服务退出关闭），记录 `client_connected` 与 `client_disconnected`，配合显式 `reconnect` 子命令记录 `client_reconnected`；
   - 修复 Codex 独立复审阻断：授权链与 `closed.budget_usage` 强校验提升至 `audit_run` 共用入口（仅 `profile == "control_stop" and state == "stopped" and stopped_from == "paused"` 允许跳过 `budget_usage`）；所有 W2C profile 强制核验 `closed.total_turns_dispatched == actual_dispatches`；`detached_disconnect` 强制核验 `connected < disconnected < d2_dispatch <= w2_read <= t2_term <= closed.at < first_reconnected` 且断连至首次显式重连全区间无任何 `client_connected`（防自动重连）。

### 15.3 变更文件 SHA-256、回归验证与 Codex 只读独立复验
- **变更文件完整 SHA-256（其余仓库与 `.agents`/`.codex` 配置文件零改动，`P4-native-team-codex-review.md` 保持 Codex 原样未触碰）**：
  - `multi_harness/scheduling/orchestrator.py`：`REF-287`
  - `multi_harness/scheduling/p4_channel.py`：`REF-288`
  - `multi_harness/scheduling/p4_engineering.py`：`REF-289`
  - `multi_harness/scheduling/p4_live.py`：`REF-290`
  - `tests/test_p4_orchestration.py`：`498c0fac927f5db7eb9e44e3f1675d63daeec021de617da965b1295b5807b843`
  - `tests/test_p4_live_integration.py`：`REF-291`
  - `loader_digest()`：`REF-292`
  - `p4_loader_digest()`：`REF-293`
- **自动化验证与历史审计（全部退出码 `0`）**：
  - `.local/mcp-venv/bin/python -m unittest tests/test_p4_orchestration.py tests/test_p4_live_integration.py -k test_w2c -v`：**8/8 PASS**（2.718s，含真实 stdio `mh_team` 与真实本地 SSE socket 断连）；
  - `.local/mcp-venv/bin/python -m unittest discover -s tests -q`：**262/262 PASS**（41.052s）；
  - `python3 -m unittest tests/test_p4_resource_scheduling.py tests/test_p4_orchestration.py -q`：**40/40 PASS**（Python 3.9.6）；
  - `.local/mcp-venv/bin/python -m multi_harness.native_audit`：**PASS**；
  - 5 次历史实机运行（`REF-009`、`REF-010`、`REF-011`、`REF-012`、`REF-013`）只读 `audit_run`：全部 **`PASS`**；`.local/team-channel/active.json` 不存在。
- **Codex 只读独立复验记录（通信路径：原生 `Codex App Server` 只读会话 `sandbox="read-only", effort="low"`，非 `mh_team` 通道验收）**：
  - 线程 `REF-215`（初审指出阻断 #1/#2）→ 线程 `REF-216`（复验通过前两项，指出 A10 首次重连时间序）→ 线程 `REF-217`（指出反例 C：自动重连上界与读回执边界）→ 线程 `REF-218`（对最终 SHA-256 与 6 组内存反例全部复验通过，签署 **代码与审计逻辑 PASS，可生成待批 W2C 请求；真实 W2C 实机验收待授权执行**）。

### 15.4 全新待批 W2C 实机窗口请求（均已 `prepare` 落盘，零提前启动）
公共约束：`sessions=2`、`max_seconds=300`、`retries=0`、`model=native-default`、`codex_effort=low`、`provider_cost_usd=unobservable_manual_only`、`provider_tokens=unobservable_manual_only`。

| 窗口 | Run ID（前12位） | Profile | 完整 Approval SHA-256 | 预算与工具白名单 | 覆盖门禁 |
| --- | --- | --- | --- | --- | --- |
| **W2C-1** | `REF-294` | `control_handoff_epoch` | `REF-295` | `max_turns=4, max_peer=0, max_del=0, parallel=1`；3 工具（`get_message`, `list_workers`, `send_message`） | A07 在途保护 + 换代升代 + 旧票据/旧代次零增量拒派 |
| **W2C-2** | `REF-296` | `engineering_fallback` | `REF-297` | `max_turns=6, max_peer=0, max_del=1, parallel=1`；4 工具（`claim_artifact`, `get_message`, `read_artifact`, `write_artifact`） | A08 primary 不可行 → `substitutions_used=1` → fallback → 独立审查与批准时刻 |
| **W2C-3a** | `REF-298` | `a09_peer_budget` | `REF-299` | `max_turns=3, max_peer=0, max_del=0, parallel=1`；3 工具 | A09 有效票据超同伴消息预算拒绝 + 全账本零增量 |
| **W2C-3b** | `REF-300` | `a09_delegate_budget` | `REF-301` | `max_turns=4, max_peer=0, max_del=0, parallel=1`；3 工具 | A09 合法委托提案触发 `delegate budget exhausted` + 全账本零增量 |
| **W2C-3c** | `REF-302` | `a09_concurrency_budget` | `REF-303` | `max_turns=4, max_peer=0, max_del=0, parallel=1`；3 工具 | A09 `parallel=1` 占用期间超并发槽拒绝 + 租约零变动 |
| **W2C-4** | `REF-304` | `detached_disconnect` | `REF-305` | `max_turns=4, max_peer=0, max_del=0, parallel=1`；3 工具 | A10 上层网页/SSE 实际断开期间本地继续完成 `wave_2` |

- **启动前置条件**：(1) 操作者重载 Antigravity `mh_team` MCP server 使 `p4_loader_ready() == True`；(2) 操作者按上表精确 `Approval SHA-256` 逐个批准启动（`--approve-channel-tools --detached`）。
- **W2C-4 人工断连/重连验收步骤**：启动后读取 `.local/p4-runs/REF-304/observer-endpoint.json` 的本地 `url`，用浏览器打开确认状态进入连接并显示心跳后，**关闭该浏览器标签页**（触发 `client_disconnected`）；待 `closed.json` 落盘后执行 `p4_live reconnect --id REF-304 --actor operator` 记录显式重连，最后运行 `p4_live audit --id REF-304` 核验。

### 15.5 当前 A07–A10 门禁诚实状态矩阵
| 门禁 | 已有实机证据 | 本轮新增自动化/替身/审计门禁证据 | 仍待实机审批执行项（不提前宣称 P4 整体 PASS） |
| --- | --- | --- | --- |
| **A07** | W2a + `REF-010`（rebalance、在途租约不变） | `test_w2c1_a07` + `test_w2c_handoff_stale_epoch...`（in-flight 拒派、换代后旧票据/同人再任命旧 epoch 零增量拒绝） | W2C-1（`REF-294`）实机运行与审计 |
| **A08** | W2a（双波并行）+ W2b（委托）+ W2b-2（产物/审查/版本绑定） | `test_w2c2_a08` + `test_w2c_a08_gate_negatives...`（primary 禁写→替代 `0->1`→fallback 写入→独立批准时刻、超限拒绝） | W2C-2（`REF-296`）实机运行与审计 |
| **A09** | `REF-010`（轮次耗尽拒派）+ `REF-011`（超消息拒绝）+ 通用负例 | `test_w2c3_a09` + `test_w2c_concurrency_slot_guard...` + `test_w2c_a09_pure_turn...`（全账本零增量快照） | W2C-3a/3b/3c 三个独立实机窗口运行与审计 |
| **A10** | `REF-010`（pause→resume）+ `REF-011`（stop-from-paused & 撤权） | `test_w2c4_a10`（本地 SSE 连接/断连/重连严格区间审计与反例 A/B/C） | W2C-4（`REF-304`）实机运行、人工关闭网页与审计 |
