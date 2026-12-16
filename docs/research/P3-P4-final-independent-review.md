# P3 最终独立复审与 C05/C07 收口评估报告（AG-LEAD）

- 日期：2026-12-14
- 审查角色：`AG-LEAD`（独立只读复审，未修改任何被审查的 Codex 产物或顶层 `multi_harness/*.py`）
- 审查对象：`HEAD=52fbdf1`（源码基线 `87e5370`，覆盖 `bdb8f23`、`1b34168`、`2c87313`、`176a9d0`）
- 依据：`docs/V1_ENGINEERING_CONTRACT.md`（契约 1.1）、`docs/decisions/ADR-009-managed-permission-boundary.md`、`docs/design/P2-P3-closeout-acceptance.md`、`docs/design/P3-P4-next-execution.md`

> **实际通信与授权路径声明**：当前项目通道 `.local/team-channel/active.json` 不存在，无有效的新增原生实机 `mh_team` 授权窗口。本轮复审未调用旧验收邮箱（`mh_acceptance_mailbox` / `mh_p3_mailbox`），未复用已关闭授权，未发起任何未授权原生模型轮次，亦未修改 `.agents/mcp_config.json`、`.codex/config.toml` 或 `.agents/hooks.json`。本报告通过项目内共享研究文档向总控与 `CODEX-SUPPORT` 提交，不冒充原生 MCP 发送。

---

## 1. 版本与配置指纹绑定

| 项目 | 值 / SHA-256（前缀或全值） |
| --- | --- |
| Git 基线 | `52fbdf1`（源码基线 `87e5370`） |
| 顶层 `sources()` / `loader_digest()` | `REF-043` |
| 项目双端配置摘要 | `.agents/mcp_config.json`: `REF-015`；`.codex/config.toml`: `REF-016` |
| `team_review.loader_ready()` | `True`（不触碰工作区前提下实测） |
| `multi_harness/admission.py` | `REF-044` |
| `multi_harness/coordination.py` | `REF-045` |
| `multi_harness/runtime.py` | `REF-046` |
| `multi_harness/project_mailbox.py` | `REF-047` |
| `multi_harness/team_review.py` | `REF-048` |
| `multi_harness/general_runtime.py` | `REF-049` |
| `multi_harness/permission_boundary.py` | `REF-050` |
| `multi_harness/shared_memory.py` | `REF-051` |
| `multi_harness/team_workspace.py` | `REF-052` |
| `multi_harness/scheduling/__init__.py` | `REF-053` |
| `tests/test_admission.py` | `REF-054` |

---

## 2. Codex 补验与增量修改逐项独立复核

### 2.1 `HIGH-1` 事务外探测与 `send_from_active` 自锁修复（`bdb8f23`）
- **源码核查**：`multi_harness/coordination.py:137-166, 284-289, 312-373` 已移除 `send_from_active` 外层重复 `_checked`，统一由 `_enqueue` 在单次 `_checked(task, "enqueue")` 中执行：**事务外**仅对目标会话执行一次 `policy.check_live`，**事务内**通过 `SAVEPOINT checked_operation` 与 `after_transaction` 回调原子校验 `_active_delivery`、`_authorize`、阅读进度回调 `before_send`、成员/路由/预算并写入 `coord_tasks` 与 `coord_mailbox_events`；若 `check_live` 等待锁超过 1 秒（`time.monotonic() - checked_at >= 1`），事务内拒绝并回滚，在独立短事务保留 `managed_audit` 拒绝记录。
- **独立复测**：
  - `test_live_calls_do_not_hold_ledger_writer`、`test_active_mailbox_token_and_scope` PASS；
  - 独立对抗脚本 `CHECK_1_STALE_LOCK_WAIT`（模拟 `check_live` 锁等待 > 1s）拒绝 `live check stale after lock wait`，`messages=0`、`dispatch_attempts=0`、`managed_audit` 落盘 `BLOCKED`；
  - 独立对抗脚本 `CHECK_2_SENDER_DRIFT_DENIED`（`check_live` 开启且发送者 `observe` 发生版本漂移）在 `send_from_active` 时抛出 `Denied: native evidence drift`，`coord_mailbox_events` 新增 `send` 为 0。
- **结论**：**PASS**。

### 2.2 并发发送 50/50 压测（`2c87313`）
- **独立复测**：在独立临时库连续执行 50 轮双线程 `Barrier(2)` 并发 `send_from_active` 压测（`test_concurrent_live_send_has_one_committed_delivery` × 50），总耗时 `0.52s`，**50/50 轮全部通过**，每轮仅 1 条成功入队、另 1 条被 `duplicate managed task` 拒绝，且 `coord_mailbox_events` 恒为 1、`dispatch_attempts` 恒为 1。
- **结论**：**PASS**。

### 2.3 身份、跨项目、恢复与失效证据准入（`bdb8f23` / `1b34168` / `2c87313`）
- **源码核查**：`Admission.restore` 校验 `managed_plan` 唯一性及 `fields["host"]["project"] == project`；`Coordination._authorize` 强制核对 `a.plan.host.project == project` 与 `managed_plan` 匹配；`Admission.validate` 核对预算漂移、任务定义漂移、任命有效性与 `stale appointment`、上游独立审查最新磁盘 SHA-256、原生配置/版本/证明/过期时间及 `t.required <= e.enforced`。
- **独立复测**：`test_restore_requires_unique_project_approval`、`test_restored_project_rejects_foreign_request`、`test_dispatch_rechecks_live_scope_and_guard`、`test_revoke_and_rollback_keeps_rejection`、`test_real_workspace_handoff_rejects_old_assignment` 与 `test_managed_permissions_c05.py` 全量通过。
- **结论**：**PASS**。

### 2.4 分页、`StrictInt`、穿插发现与冷启动加载校验（`bdb8f23` / `1b34168`）
- **独立复测**：
  - `CHECK_3_PAGE_VALIDATION`：通过真实 FastMCP `server("antigravity")` 校验 `page=True`、`page=False`、`page=-1`、`page="0"` 全部被拒绝；
  - `CHECK_4_AUDIT_INTERLEAVE_AND_GUARDS`：验证 `audit_calls` 允许在分页间合法穿插 `list_workers`，同时缺页（`len(reads) != len(pages)`）或末页前提前 `send_message` 被显式拒绝而不抛出未捕获 `IndexError`；
  - `LOADER_READY_SENSITIVITY`：在隔离临时源码副本上实测 `loader_ready()` 初始为 `True`，向 `admission.py` 追加 1 字节换行后立即变为 `False`（未改动运行中进程）；
  - `.local/team-channel/` 最新实机复审运行（`1b34168` 窗口）配置文件核验：`started_at < loader_verified < closed_at` 为 `True`、`started_files == closed_files` 为 `True`、`cold=True`、`closed_state="drained"`、`profiles.json` 中两端均仅授权 `['get_message', 'list_workers', 'send_message']` 且 `enforced=[]`。
- **结论**：**PASS**。

---

## 3. 全量回归与历史版本绑定 C01–C06 只读复核

### 3.1 最新源码全量回归
- 命令：`.local/mcp-venv/bin/python -m unittest discover -s tests -q`（Python 3.12.16）
- 结果：**205/205 PASS**，耗时 `19.970s`，退出码 `0`（0 failures，0 errors）。

### 3.2 历史 C01–C06 只读审计复核（无新增原生模型轮次）

| 对应门禁 | 只读审计命令（脱敏） | 退出码 | 输出 SHA-256 | 核心证据摘要 |
| --- | --- | --- | --- | --- |
| C01 原生通信与客户端显示 | `.local/mcp-venv/bin/python -m multi_harness.native_audit` | `0` | `REF-055` | `PASS: native history, receipts, tool calls and mailbox events` |
| C02 Codex 人工接管 | `.local/mcp-venv/bin/python -m multi_harness.closeout audit <codex_closeout_id>` | `0` | `REF-056` | `PASS Codex resume ...` |
| C02 AG 人工接管 | `.local/mcp-venv/bin/python -m multi_harness.ag_closeout audit --run-dir <ag_closeout_dir>` | `0` | `REF-057` | `status="PASS", human=0, attempts=1` |
| C06 AG 故障恢复 | `.local/mcp-venv/bin/python -m multi_harness.ag_fault_recovery audit --run-dir <ag_fault_dir>` | `0` | `REF-058` | `status="PASS", attempts=2` |
| C03/C04 首轮长程运行 | `.local/mcp-venv/bin/python -m multi_harness.general_runtime audit <long_r1_id>` | `0` | `REF-059` | `phases={"completed":3}, transport="PASS", both_directions=true` |
| C04 第二轮共享文件交接（当前源码保护校验） | `.local/mcp-venv/bin/python -m multi_harness.general_runtime audit <long_r2_id>` | `1`（预期拒绝） | — | `review interception code revision before verifying`（当前 `permission_boundary.py` 已扩展，版本锁正确拒绝） |
| C04 第二轮共享文件交接（绑定历史快照 `04fa496`） | 隔离临时目录导出 `04fa496:multi_harness/`（29/29 文件与起止快照 100% 匹配），进程内将 `artifact_mailbox.ROOT` 指向该快照后执行 `gr.audit(...)` | `0` | — | `revisions=["REF-060","REF-061"], discovery_intercepted=true, transport="PASS", both_directions=true` |
| C05 通道实机权限画像与分页复审（`1b34168`） | `.local/mcp-venv/bin/python -m multi_harness.team_review audit --id <review_run_id>` | `0` | `REF-062` | `phases={"completed":3}, peer_messages=2, reads=3, transport="PASS", both_directions=true, truncated_sender_bodies=0` |

---

## 4. C05a–d 与 C07 逐条结论

| 检查项 | 状态 | 绑定依据与说明 |
| --- | --- | --- |
| **V1-C01** | **PASS** | 保留既有三轮原生通信与用户目视确认；`native_audit` 退出 `0`（`REF-055`）。 |
| **V1-C02** | **PASS** | 双端人工接管（HT-01–05）只读审计均退出 `0`（`REF-056` / `REF-057`），不重复真人接管。 |
| **V1-C03** | **PASS** | 首轮长程审计与 `extension_probe` 退出 `0`（`REF-059`），`test_adapter.py` / `test_registry.py` 全通过。 |
| **V1-C04** | **PASS** | 第二轮真实双端文件交接绑定历史快照 `04fa496`（29/29 文件一致，产物 `REF-060` / `REF-061`）复核退出 `0`；当前 `shared_memory.py` / `team_workspace.py` 回归全通过。 |
| **V1-C05a** | **PASS** | 受管身份、跨项目、旧/伪造令牌、重复投递、文件所有权与冲突写入在真实 MCP `stdio` 子进程与服务端负例中全被拒绝且无越权副作用。 |
| **V1-C05b** | **PASS** | 双端 `NativePermissionProfile` 区分 `managed_operation` / `task_hard_limit` / `config_declaration` / `supplemental_observation` / `unmanaged_native`；`team_review` 实机 `profiles.json` 明确 `enforced=[]`，未将配置声明或单次 Hook 冒充硬限制。 |
| **V1-C05c** | **PASS** | `Admission` + `Coordination` + `evaluate_task_admission_boundary` 在提交与派发双重入口阻断未知/不足硬限制、配置/版本/证明漂移及过期会话，负例中 `dispatch_attempts=0` 与原生调用为 0。 |
| **V1-C05d** | **PASS** | 拒绝与越权通过 `SAVEPOINT` + `after_transaction` 独立落盘 `managed_audit` / `tw_audit`，`unknown` 冻结不重放，恒声明 `native_write_revoked=False`，保留独立人工接管。 |
| **V1-C06** | **PASS** | `ag_fault_recovery`（`REF-058`）与 `test_admission.py` 断连重启/未知冻结复核通过。 |
| **V1-C07** | **RECOMMEND_PASS_FOR_CONTROLLER_SIGN_OFF** | 以上 C01–C06 与 C05a–d 全部满足契约 1.1 与 ADR-009 要求，全量回归 `205/205 PASS`；AG-LEAD 正式建议总控合账放行 C07。在总控完成最终合账前，本报告不自行宣布 P3 已合账或 P4 实机验收已通过。 |

---

## 5. 非阻塞观察（供 P4 建设与后续维护跟踪）

1. **`[MEDIUM-1]` `coordination.py:_checked` 对发送者实时探测的范围**：`send_from_active` / `propose` 时 `_checked(task, "enqueue")` 仅对目标任务的会话执行 `policy.check_live`，发送者依赖事务内 `policy.observe` 核验（实测 `CHECK_2` 已确认发送者漂移仍会被 `observe` 拒绝）。P4 编排层在派发与委托入口对发送者、接收者双端均显式调用最新权限画像核验。
2. **`[LOW-1]` 系统 Python 3.9.6 兼容性**：`test_admission.py:586`（`test_cold_start_requires_fresh_bridge_and_no_old_loader`）导入 `team_review.py` -> `project_mailbox.py` 时触发 `import tomllib` 缺模块错误（系统 Python 3.9.6 无 `tomllib`，项目 `.local/mcp-venv/bin/python` 3.12.16 全部 205/205 通过）。P4 新增模块统一仅使用 Python 3.9+ 标准库。
3. **`[LOW-2]` `loader_digest()` 扫描深度**：`project_mailbox.loader_digest()` 与 `general_runtime.sources()` 仅扫描 `multi_harness/*.py`。当前 `multi_harness/scheduling/` 未由 MCP 服务端加载，摘要保持有效；未来若 MCP 服务端导入子包，须升级为递归扫描。
4. **`[LOW-3]` `multi_harness/scheduling/__init__.py` 前置原型局限**：单 `Lane` 绑定单一 `mailbox_instruction` 且单成员 `human=1` 会使全项目暂停。P4.1–P4.4 正式编排器与资源感知调度模块将独立演进解决该限制，不改动既有原型。
