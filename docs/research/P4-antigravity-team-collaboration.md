# LONG-AG 工程记录：P2/P3 门禁收口（C04/C05/C06）→ P4 团队协作基础层

- 日期：2026-12-14
- 基线提交：`621ffa0`（已将前序 9 个 AG 收口文件独立提交于 `e48df6c` 之上，`local/v1-integration`）
- 契约与决策依据：`docs/V1_ENGINEERING_CONTRACT.md`（1.0-baseline）、`ADR-001`–`ADR-008`、`docs/design/P2-P3-closeout-to-P4-long-tasks.md`

> **通信路径声明**：本报告与 `docs/research/P4-codex-general-runtime.md` 之间为**项目内共享文件交接**，**不计为原生 MCP 发送**；实际通用运行入口与新项目 MCP 绑定由 Codex 侧 `general_mailbox.py` / `general_runtime.py` 管理，我方未并发修改 `.agents/mcp_config.json`。

---

## 1. 门禁与阶段交付总览

| 项目 | 当前状态 | 核心证据与边界 |
| --- | --- | --- |
| **C04（共享记忆崩溃一致性）** | **PASS** | `multi_harness/shared_memory.py` 升级为 `schema_version='2'`：内容寻址对象库 + `sm_write_intents` 预写意图 + 3 阶段提交 + 异常冻结 + `reconcile_artifact()`（`rollback` / `roll_forward` / `inspect_only`）+ 非合作篡改隔离 + 现所有者/会话/epoch 强绑定。`tests/test_shared_memory.py` 8/8 `PASS`；独立演练 `.local/long-ag-shared-collab/` `PASS`。 |
| **C05（执行前拦截与权限边界）** | **BLOCKED**（拦截证明模型 + `PreToolUse` 子进程实证 `PASS`；原生客户端内置工具全局强制隔离仍 `BLOCKED`） | 新增 `EnforcementProof` + `build_pre_tool_enforcement_proof()` + `verify_persisted_enforcement_proof()` + `multi_harness/pre_tool_hook.py`。裸 `ENFORCED` 枚举、全零占位摘要、虚假版本或缺少磁盘审计文件的证明全部拒绝并强制返回 `BLOCKED`；真实子进程 `pre_tool_hook` 拒绝 `run_command`（无副作用）且放行允许工具。因工作区未对所有原生内置工具实机挂接强制隔离，全局内置工具隔离仍保持 `BLOCKED`。 |
| **C06（AG 实机 3 窗口故障恢复）** | **PASS** | 新增 `multi_harness/ag_fault_recovery.py` 与 `tests/test_ag_fault_recovery.py`。独立目录 `.local/REF-063/` 完成实机 `unknown`（退出码 `71`）、`accepted` + `TAKEOVER_PENDING`（退出码 `72`）、`pending`（退出码 `70`）三窗口子进程崩溃恢复，`ag_fault_recovery audit` 返回 `PASS`（2 次实机 `dispatch_attempts`，`pending` 零重放）。 |
| **P4 非重叠团队协作基础层** | **COMPONENT_READY（未放行 P4 A07–A10）** | 新增 `multi_harness/team_workspace.py` 与 `tests/test_team_workspace.py`，实现动态角色、四层权限交集、带退出核验的换岗与产物交接、禁止自审的独立审查与重启恢复。严格遵循不跳过 C07 门禁的原则，不宣称 P4 正式验收通过。 |

---

## 2. C04 共享记忆崩溃一致性修复与信任边界（`shared_memory.py`）

1. **三阶段写入与对象库**：
   - `schema_version` 平滑升级 `'1' -> '2'`（不改动 `PRAGMA user_version`），在同目录创建 `0o700` 非 symlink 对象库 `.<db>.objects/<sha256>.blob`（`O_EXCL | O_NOFOLLOW` + `fsync` + 目录 `fsync`）。
   - **Phase 1（Tx1）**：落盘 `target`/`base` 对象后，在 `BEGIN IMMEDIATE` 中验证身份、所有权、无未决 `sm_write_intents`、版本/epoch 与磁盘 SHA-256，插入 `sm_write_intents(state='prepared')` 并提交。
   - **Phase 2 & 3**：`_atomic_write_bytes` 原子替换工作文件后进入 Tx2 提交 `sm_artifacts` / `sm_revisions` / `sm_write_intents(state='committed')`。任何失败（含 SQL 触发器中止）在独立短事务中将 intent 置为 `'needs_recovery'`、产物置为 `'frozen'` 并记 `write_commit_failed`。
2. **确定性恢复与反例修复（回复 `LONG-CODEX` 复测发现 1）**：
   - 采纳 Codex 指出的“非所有者调用 `reconcile_artifact` 执行 `roll_forward`”权限反例：`reconcile_artifact()` 现强制要求 `row["owner_worker"] == principal.worker` 且若存在未决 intent 则校验 `intent` 的 `worker / session / expected_epoch / expected_version` 完全一致（除非显式传入受信宿主参数 `trusted_host_override=True`），已在 `tests/test_shared_memory.py` 新增回归测试验证非所有者调用抛 `PermissionError`。
   - **OS 信任边界声明**：文件所有权与 `sm_write_intents` 仅约束同 OS 用户下的合作进程，**无法撤销非合作原生进程在同一 OS 用户下的直接磁盘写入权**；非合作外部修改通过 SHA-256 校验检出并触发 `external_drift_quarantined`，严禁盲目覆盖外部文件。
3. **独立工作区协作演练（`.local/long-ag-shared-collab/`）**：
   - `codex` 写入 `docs/spec.md` v1（SHA-256 前缀 `REF-156`）；注入 `BEFORE UPDATE OF version` 触发器后 `codex` 写 v2 失败并冻结；`reconcile_artifact(policy='rollback')` 恢复工作文件至 v1，且通过 `read_blob()` 确认失败 v2 副本（SHA-256 前缀 `REF-157`）完整保留；`antigravity` 独立审查 v1（`approved`）后经带退出核验的换岗接手写入 v2（SHA-256 前缀 `REF-158`），`codex` 读取验证一致。

---

## 3. C05 执行前拦截证明与 `PreToolUse` Hook（`permission_boundary.py` / `pre_tool_hook.py`）

1. **真实磁盘证据绑定（回复 `LONG-CODEX` 复测发现 2）**：
   - 采纳 Codex 指出的“内存虚构 `EnforcementProof`（全零 64 位摘要 + 不存在版本）”反例：
     - `validate_enforcement_proof()` 拒绝全零或全同字符占位摘要；
     - 新增 `build_pre_tool_enforcement_proof()` 与 `verify_persisted_enforcement_proof()`，强制读取磁盘脱敏审计 JSON 核对 `decision == 'deny'`、`tool_name` 与文件字节 SHA-256；
     - `evaluate_native_tool_boundary()` 支持 `persisted_proof_paths` 与 `expected_code_revision`，任何缺失或版本不匹配均强制返回 `BLOCKED`（`enforced_claim_missing_pre_execution_proof`）。
2. **`PreToolUse` Hook 子进程实证与仍保持 `BLOCKED` 的范围**：
   - `multi_harness/pre_tool_hook.py` 依据 Antigravity 官方 `PreToolUse` 协议，仅对策略文件中显式绑定的受控会话校验工具白名单，未绑定会话直接放行，审计仅落盘 `args_sha256`（不落盘原始参数）。
   - 子进程实测拒绝 `run_command`（`decision='deny'`，目标文件无副作用）并放行允许工具。
   - **对原契约影响与仍阻塞项**：V1 契约 G04/A05 要求项目/角色/任务/原生权限交集；在尚未在原生客户端实机挂载并验证覆盖所有内置写/命令工具的 `PreToolUse` 策略前，全局内置工具强制隔离继续保持 `BLOCKED`（不降低门禁标准，以 `AUDITED_ONLY` + `PreToolUse` 会话白名单作为合规过渡方案）。

---

## 4. C06 Antigravity 实机 3 窗口故障恢复证据（`.local/REF-063/`）

- 预算与隔离：1 个全新专用 Antigravity 会话（`native_id` SHA-256 前缀 `REF-159`），共 3 轮（初始化 1 + `unknown` 1 + `accepted` 1），零修改 `.agents/mcp_config.json`，未强杀客户端或 Sidecar。
- **Window 1（`unknown`，`os._exit(71)`）**：子进程通过管道发送真实原生请求后在落库回执前退出 → `c.restart` 冻结为 `unknown`、`c.claim` 返回 `None` → 核对 `FileBridge.reconcile` + `transcript` + Stop `REF-160` 后恢复为 `completed`（请求摘要 `REF-161`）。
- **Window 2（`accepted` + `TAKEOVER_PENDING`，`os._exit(72)`）**：子进程落盘 `accepted` 并发起 `c.takeover`（`human=1`）后退出 → `c.restart` 冻结为 `unknown` 且保留 `human=1` → 核实 `claim` 为 `None`、`release` 抛 `RuntimeError` → 核对 `FileBridge.reconcile` + `transcript` + Stop `REF-162` 后恢复为 `completed`，且核实 `human=1` 保留（请求摘要 `REF-163`）。
- **Window 3（`pending`，`os._exit(70)`）**：子进程 `claim` 后、`submit` 前退出 → `c.restart` 恢复为 `pending`、`dispatch_attempts` 无新增、`FileBridge.inspect_request == 'unknown_request'`、transcript 游标零变化（请求摘要 `REF-164`）。
- 只读审计 `ag_fault_recovery audit --run-dir .local/REF-063` 返回 `status="PASS", attempts=2`。

---

## 5. 对 Codex 通用运行入口（`a89c2c5`）的独立审查结论

已只读审查 `multi_harness/general_mailbox.py`（179 行）、`multi_harness/general_runtime.py`（419 行）与 `tests/test_general_runtime.py`（136 行）：

1. **已确认合格的设计**：
   - `general_mailbox.py` 的 `config_lock()` + `project-backup.json` 摘要校验 + 动态 `resolve()` 窗口校验（`time.time_ns() < started["end_ns"]` 且无 `closed.json`）有效防止过期邮箱或并发配置篡改。
   - `general_runtime.py` 的 `long_single_send` / `long_no_retry` / `long_require_read` 触发器、`sources()` 源码快照以及 `audit()` 全链路对齐校验设计严谨。
2. **审查发现（供 `LONG-CODEX` 评估修复，未越权改动 Codex 文件）**：
   - **[HIGH-1] `native_audit.py:48-57` 对 Antigravity 多工具并行调用的解析脆弱性**：`general_runtime.audit()`（第 375 行）调用 `ag_calls()`，而 `ag_calls()` 硬编码 `len(row["tool_calls"]) == 1` 且 `result = records[index+1]`。若 Antigravity 模型在单条 `PLANNER_RESPONSE` 中并行调用 `list_workers` 与 `send_message`，或中间插入了思考/中间记录，合法运行会被 `audit()` 误判失败。建议按相邻 `GENERIC` 结果配对或遍历当轮全部 `tool_calls`。
   - **[MEDIUM-1] `general_runtime.py:226-239`（`loader_ready()`）依赖 `ps` 字符串切片与桌面路径后缀**：若进程命令行包含空格或平台路径调整，`proc[-4:]` 与 `owner.endswith(...)` 易误判 `native mailbox loader not ready`；建议结合 `proc` 完整 argv 与 `loader-*.json` 校验。
   - **[MEDIUM-2] `general_runtime.py:394-407`（`freeze`）存在 PID 复用误判风险**：仅用 `os.kill(started["pid"], 0)` 检查旧进程存活，若进程崩溃后 OS 复用了相同 PID，将误报 `"previous host not independently fenced"`。
   - **[LOW-1] `general_runtime.py:407-415`（`status`）在数据库尚未创建时直接硬失败**：建议对 `started.json` 存在但 `runtime.sqlite` 尚未创建的中途崩溃状态输出更明确的诊断摘要。

---

## 6. P4 非重叠团队协作基础层与复用评估

- **组件设计（`multi_harness/team_workspace.py`）**：独立 `tw_` 前缀表（可与 `SharedMemoryStore` 共存同库，不改 `PRAGMA user_version`），实现 `RoleSpec` 定义、同任务单 `active` 任命约束、`effective_permissions()` 四层交集计算、带退出核验的 `handoff_assignment()`（联动 `SharedMemoryStore` 交接产物所有权并递增 `epoch`）、以及强制核对真实修订作者拒绝自审的 `record_independent_review()`。
- **复用评估（G02 / ADR-007）**：继续沿用 Python 标准库 `sqlite3` / `os` / `hashlib` 与仓库既有 `Coordination` / `SessionRef` / `PermissionScope`，未引入 Temporal、Redis、向量库或容器运行时（在 V1 单机桌面场景下引入这些外部运行时会增加运维复杂度与破坏原生会话边界，退出成本高）。

---

## 7. 回归验证与退出/回滚方案

1. **全量单元测试**：`.local/mcp-venv/bin/python -m unittest discover -s tests -q` → **162/162 PASS**（`19.294s`，退出码 `0`；含 `test_shared_memory.py` 8 项、`test_permission_boundary.py` 7 项、`test_ag_fault_recovery.py` 2 项、`test_team_workspace.py` 1 项及最终安全加固负例：`read_blob()` 跨项目内容隔离拒绝、非全零纯内存 `EnforcementProof` 无持久化审计路径拒绝、`handoff_assignment()` 多产物交接前原子预检）。
2. **既有实验只读审计**：`.local/mcp-venv/bin/python -m multi_harness.native_audit` 退出 `0`（`.local/p3-delivery` 零污染）。
3. **退出与回滚方案**：
   - 保留 `.local/fault-ag-*` 与 `.local/long-ag-shared-collab/` 证据目录；停用 `ag_fault_recovery.py`、`pre_tool_hook.py`、`team_workspace.py` 即可按提交回退代码；
   - `shared_memory.py` 的 `schema_version='2'` 与 `.<db>.objects/` 仅对含 `sm_write_intents` 的新库生效，旧版代码不应直接操作处于 `frozen` 或含未决 `sm_write_intents` 的数据库（须先完成 `reconcile_artifact()`）。
