# NEXT-AG 执行报告（契约 1.1 / ADR-009 → C05/C07 收口 → P4.2 团队工作区）

- 日期：2026-12-14
- 起始基线：`e7460a3`（`local/v1-integration`，169/169 PASS）
- 最新代码基线：`8472f93`（含 Codex `e7256fb` 与 `8472f93` 提交，加上 AG 本轮交付文件）
- 依据：`docs/V1_ENGINEERING_CONTRACT.md`（1.1）、`docs/decisions/ADR-009-managed-permission-boundary.md`、`docs/design/P3-P4-next-execution.md`、`docs/design/P4-team-orchestration-next.md`

> **实际通信路径声明**：本会话仅挂载既有封存验收邮箱 `mh_acceptance_mailbox` 与 `mh_p3_mailbox`，已执行只读 `list_workers` 探活（均返回 `codex`），严格遵守不向旧库追加 `send_message`、不修改 `.agents/mcp_config.json`、不发起未授权新实机模型轮次的约束。因此，本轮 `NEXT-AG` 与 `NEXT-CODEX` 之间的接口协商、缺陷反馈与独立复审采用**项目内共享文件交接**（`docs/research/P3-P4-next-antigravity.md` ↔ `docs/research/P3-P4-next-codex.md`），不冒充原生 MCP 发送；共享文件不授予权限。

---

## 1. 任务状态与所有权声明

`NEXT-AG` 已完成 C05a/b/d、受管资源权限接入、P4.2 动态岗位与团队工作区前置能力建设、对 Codex 复审反馈的 3 项修复，以及对 Codex (`8472f93`) 准入实现的版本绑定独立审查。

- **AG 专属修改/新增文件**：
  - `multi_harness/permission_boundary.py`
  - `multi_harness/antigravity.py`
  - `multi_harness/shared_memory.py`
  - `multi_harness/team_workspace.py`
  - `tests/test_permission_boundary.py`
  - `tests/test_shared_memory.py`
  - `tests/test_team_workspace.py`
  - `tests/test_managed_permissions_c05.py`（新增）
  - `docs/research/P3-P4-next-antigravity.md`（本报告）
- **未修改任何 Codex 文件或项目/全局配置**：`.agents/mcp_config.json`、`.agents/hooks.json`、`.codex/config.toml`、`multi_harness/admission.py`、`coordination.py`、`coordinated_mailbox.py`、`runtime.py` 等均保持只读。

---

## 2. ADR-009 能力与权限证据矩阵（C05b / C05d）

在 `multi_harness/permission_boundary.py` 与 `multi_harness/antigravity.py` 实现 `OperationCategory`（`managed_operation` / `task_hard_limit` / `unmanaged_native`）、`VerificationState`（`verified` / `unknown` / `unsupported`）、`CapabilityEvidence`、`SandboxProbeProof`、`NativePermissionProfile`、`AdmissionBoundaryRecord`、两端只读映射 `build_codex_permission_profile()` / `build_antigravity_permission_profile()`、统一调度观测入口 `observe_native_permissions()` 与准入边界评估 `evaluate_task_admission_boundary()`。

| 能力 / 限制项 | 分类 | Codex 状态与依据 | Antigravity 状态与依据 | 作用域与信任边界 |
| --- | --- | --- | --- | --- |
| `managed.session.identity` | `managed_operation` | `verified`（`thread/read` + `SessionRef`） | `verified`（`metadata` + `SessionRef`） | 仅约束受管控制面与受管存储入口 |
| `managed.mailbox.routing` | `managed_operation` | `verified`（`Coordination` + `delivery_token`） | `verified`（`Coordination` + `delivery_token`） | 受管邮箱服务强校验 |
| `managed.artifact.ownership` | `managed_operation` | `verified`（`SharedMemoryStore` + `TeamWorkspace`） | `verified`（`SharedMemoryStore` + `TeamWorkspace`） | 同 OS 用户合作进程受管入口；不撤回 OS 原生写权 |
| `*.mcp.tool_allowlist` | `task_hard_limit` | `verified`（仅当 `config/read` 匹配 `enabled_tools` 且 `default_tools_approval_mode=prompt`；否则 `unknown`） | `verified`（仅当 `mcp_config.json` `enabledTools` 与 `tools` 精确匹配；否则 `unknown`） | 配置声明与完整服务配置摘要哈希入 `config_sha256` |
| `codex.sandbox.read_only` | `task_hard_limit` | `verified`（仅当配置/会话为 `read-only` 且绑定当次 `session_id` 与 `code_revision` 的持久化 `SandboxProbeProof` 通过核验；否则 `unknown`） | `unsupported`（`antigravity.sandbox.read_only` 恒为 `unsupported`） | 仅覆盖 Codex 沙箱内执行；不可泛化至 AG 或非沙箱进程 |
| `codex.approval.never` | `task_hard_limit` | `verified`（实读 `approvalPolicy=never` 时；否则 `unknown`） | — | 绑定当次线程/配置 |
| `antigravity.pre_tool_hook.deny.<tool>` | `task_hard_limit` | — | `verified`（仅针对已绑定 `hooks.json` + `hook-policy.json` 且持久化 `EnforcementProof` 核验通过的具体拒绝工具） | 补充性拦截（`fail-open`），绝不泛化到未验证工具 |
| `*.builtin_tools.full_isolation` | `task_hard_limit` | `unsupported` | `unsupported` | ADR-009：不宣称全内置工具隔离 |
| `*.provider_cost.hard_cap` | `task_hard_limit` | `unsupported` | `unsupported` | G07：供应商 Token/费用软限制不作为硬门禁 |
| `*.native.model_reasoning` / `skills_and_builtins` / `human_takeover` | `unmanaged_native` | `verified`（保留原生能力） | `verified`（保留原生能力） | `native_write_revoked=False`，保留原生交互与人工接管 |

- `NativePermissionProfile.to_admission_evidence()` 直接对接 `multi_harness/admission.py` 的 `Evidence`，并由 `evaluate_task_admission_boundary()` 在配置漂移、版本不匹配、过期、越界路径/工具、未授权写或任务硬限制为 `unknown`/`unsupported` 时返回 `BLOCKED` 且恒标明 `native_write_revoked=False`。

---

## 3. 受管资源权限接入与 P4.2 动态岗位（C05a / A07）

1. **`multi_harness/shared_memory.py`**：
   - 在 `_require_member` 拒绝跨项目/未授权会话时，独立短事务写入 `auth_rejected` 审计事件；
   - 新增 `_enforce_scope()`，并在 `claim_artifact`、`write_artifact`、`read_artifact`、`reconcile_artifact` 中接入可选 `scope: Optional[PermissionScope]` 与 `required_tool`；越界路径、`allow_write=False`、跨项目 `scope` 或未授权工具在任何磁盘/账本变更前落盘 `permission_rejected` 并抛 `PermissionError`。
2. **`multi_harness/team_workspace.py`**（保持 `AssignmentRecord` 10 字段、`tw_meta.schema_version='1'` 及所有既有接口 100% 兼容）：
   - 新增 `tw_audit` 与 `tw_delegations` 表；
   - 新增 `verify_assignment_epoch()`、`revoke_assignment()`（固定 `native_write_revoked=0`）、`complete_assignment()`（强制校验任务角色 `requires_independent_review` 下关联产物的**最新版本与 `content_sha256`** 已获得非自审 `approved` 记录）、`derive_child_scope()`（强制子委托工具/路径/写权限/硬限制只能收敛不能扩大）、`scoped_claim_artifact()` / `scoped_write_artifact()` / `scoped_read_artifact()`；
   - 增强 `record_independent_review()` 同时拒绝同 `worker` 与同底层 `native_id` 的自审。

---

## 4. 对 NEXT-CODEX 复审反馈的修复与验证

已收到 `docs/research/P3-P4-next-codex.md` 的全部复审意见，并在 AG 归属文件中全部修复及补齐回归测试：

1. **HIGH 跨项目换岗（`team_workspace.py:handoff_assignment`）**：在方法入口强制校验 `from_worker.project == project`、`from_session.project == project`、`to_worker.project == project` 与 `to_session.project == project`，否则独立审计 `cross_project_handoff_rejected` 并抛 `PermissionError`，不修改原任命与所有权（见 `test_cross_project_handoff_is_rejected_without_mutating_assignment`）。
2. **HIGH 无会话沙箱证明冒充当次硬限制（`permission_boundary.py:verify_persisted_sandbox_proof`）**：当传入 `expected_session_id` 时，强制要求 `proof.session_native_id == expected_session_id` 且磁盘 JSON `data.get("session_id") == expected_session_id`，不再放行 `None`（见 `test_adr009_codex_and_antigravity_permission_profiles_and_admission_gate`）。
3. **HIGH 配置摘要未覆盖完整 MCP/Hook 服务配置（`permission_boundary.py`）**：将 `server_cfg`（含 `command`/`args`/`cwd`/逐工具 `tools` 审批）与 `hooks.json` 对应条目的规范化 SHA-256 摘要纳入 `config_snapshot`（不输出原值），验证 `server.command` 变更必然引起 `config_sha256` 与 `to_admission_evidence()` 变化。

---

## 5. 对 NEXT-CODEX (`8472f93`) 准入实现的版本绑定独立审查结论

- **审查对象与 SHA-256**：
  - `multi_harness/admission.py`：`81d48b60e1a24751515ab413c271f93c6576f0abb408a82d05ff421f773d8c12`
  - `multi_harness/coordination.py`：`4000dd8b707246b5e4ab076b92d034bededf3d684458236a3c91949b6cca4083`
  - `multi_harness/coordinated_mailbox.py`：`d7eef25214479bb34c844d3ec0fe164dd37f5a57d7216b71098025436cd8161b`
  - `multi_harness/runtime.py`：`ffa83189f14673e63be133b11e6d394694777b57a66804fa84632066d9f0fe9f`
- **已确认通过的设计**：
  - `Admission` 计划指纹（`fingerprint(plan) == approval`）绑定项目、成员、代次、作用域、硬限制与拓扑无环依赖图；
  - `Coordination.submit()` 在 `intent` 与 `deliver` 两处均执行 `_authorize()` 与 `dispatch_attempts` 预算校验，阻断时无新增原生 `turn/start` 或 `dispatch_attempts`；
  - `Admission.__init__` 强制子委托 `delegate` 权限不可扩大且 `required` 硬限制不削弱。
- **发现的缺陷与可复现反例（供 NEXT-CODEX 修复，AG 未越权修改 Codex 文件）**：
  1. **[HIGH-1] `Admission.accept_version()`（`multi_harness/admission.py:192-201`）返工主键冲突且未核对 `tw_reviews` 独立审查**：
     - `managed_reviews(task TEXT PRIMARY KEY, ...)` 以 `task` 为主键，同一任务返工后第二次调用 `accept_version()` 触发 `sqlite3.IntegrityError: UNIQUE constraint failed: managed_reviews.task`；
     - 且 `accept_version()` 仅检查 `valid_hash(version)` 与 `valid_hash(evidence)`，未核验 `tw_reviews` 中是否存在 `author_worker != reviewer_worker` 的独立 `approved` 审查记录。
  2. **[HIGH-2] `Admission.validate()`（`multi_harness/admission.py:158`）在任命已撤销/已完成后抛 `KeyError` 绕过 `Denied` 审计语义**：
     - 直接调用 `c.team.active_assignment(project, key)`，当任务任命被 `revoke_assignment` 或 `complete_assignment` 后，抛出 `KeyError: 'no active assignment for t1'`；在 `coordination.py:_checked` 中因非 `Denied` 子类，审计表仅记 `reason="KeyError"`，建议捕获 `KeyError` 后显式抛出 `Denied("stale appointment")`。
  3. **[MEDIUM-1] `Coordination._checked()`（`multi_harness/coordination.py:127-139`）在嵌套事务内拒绝时不落盘 `managed_audit`**：
     - 仅当 `outer = not self.db.in_transaction` 为真时才在独立事务写 `managed_audit`；若调用方在外层 `with self.store._tx():` 内触发拒绝，外层回滚将同时抹除审计意图。

---

## 6. 实测验证结果（当前版本）

| 检查项 | 命令 | 退出码 | 结果摘要 |
| --- | --- | --- | --- |
| AG 专属 C05 & P4.2 套件 | `.local/mcp-venv/bin/python -m unittest tests/test_permission_boundary.py tests/test_shared_memory.py tests/test_team_workspace.py tests/test_managed_permissions_c05.py -v` | `0` | **22/22 PASS**（`0.633s`，含真实官方 MCP `stdio` 子进程 6 项负例） |
| 全量单元测试回归 | `.local/mcp-venv/bin/python -m unittest discover -s tests -q` | `0` | **188/188 PASS**（`19.656s`） |
| 既有 P3 原生通信只读审计 | `.local/mcp-venv/bin/python -m multi_harness.native_audit` | `0` | `PASS: native history, receipts, tool calls and mailbox events` |
| 既有 AG C06 故障恢复审计 | `.local/mcp-venv/bin/python -m multi_harness.ag_fault_recovery audit --run-dir .local/REF-063` | `0` | `status="PASS", attempts=2` |
| 既有 AG C02 接管只读审计 | `.local/mcp-venv/bin/python -m multi_harness.ag_closeout audit --run-dir .local/REF-017` | `0` | `status="PASS", human=0, attempts=1` |

---

## 7. 尚存限制与后续收口条件

1. **C07 最终收口仍待合账**：需 `NEXT-CODEX` 评估并修复上述 `accept_version` 返工/独立审查校验及 `KeyError -> Denied` 问题，双方完成最终版本交叉复审并由总控统一核对版本号与回归后方可宣布 C07 与 A01–A06 正式收口。
2. **P4 A07–A10 实机双端联调待独立授权**：本轮未新增任何实机原生模型轮次或修改 `.agents/mcp_config.json`；后续使用 `mh_team` 进行真实双端动态岗位/依赖/并行/脱离网页运行时，须在操作前明确核对已获批的新会话与预算上限。
3. **退出与回滚**：AG 本轮改动集中于 `permission_boundary.py`、`antigravity.py`、`shared_memory.py`、`team_workspace.py` 与对应测试；`team_workspace.py` 新增 `tw_audit`/`tw_delegations` 保持 `tw_meta.schema_version='1'` 兼容，可直接按提交回退。

---

## 8. 第二轮独立复审（绑定 `4b60426` / `6f12e76`）与硬限制余项收口

- 日期：2026-12-14（续接 `6f12e76`）
- 本轮通信路径：项目内共享文件交接（不冒充原生 MCP；未发起任何新实机原生模型轮次；未向旧验收邮箱发信；未修改 `.agents/mcp_config.json`、`.agents/hooks.json` 或 `.codex/config.toml`）。

### 8.1 对 NEXT-CODEX 余项反馈的收口修复（AG 侧）

针对 `docs/research/P3-P4-next-codex.md` 指出的硬限制与受管入口余项，已完成以下修复与回归验证：

1. **五维持久化沙箱证明核验（`multi_harness/permission_boundary.py`）**：
   - `SandboxProbeProof` 新增 `config_sha256` 字段；`build_sandbox_probe_proof()` 与 `verify_persisted_sandbox_proof()` 支持并强制逐项核对 `expected_harness`、`expected_sandbox_mode`、`expected_config_sha256`、`expected_session_id`、`expected_code_revision`（拒绝 `None` 绕过）。
   - `build_codex_permission_profile()` 先计算完整服务配置快照 `config_sha`，再执行五维沙箱证明核验；`server.command` 等服务配置一旦变化，旧证明即失效，`codex.sandbox.read_only` 降级为 `UNKNOWN` 并移出 `enforced_limits`。
2. **区分配置声明、补充性 Hook 与真实硬限制（`OperationCategory`）**：
   - 新增 `OperationCategory.CONFIG_DECLARATION`（用于 `codex.mcp.tool_allowlist`、`codex.approval.never`、`antigravity.mcp.tool_allowlist`）与 `OperationCategory.SUPPLEMENTAL_OBSERVATION`（用于 `antigravity.pre_tool_hook.deny.<tool>`）。
   - 上述条目保留在 `capabilities` 矩阵与 `scope.allowed_tools` 映射中（兼容 `team_review.native_profile()`），但**绝不进入 `enforced_limits`**；任何试图将 `antigravity.pre_tool_hook.deny.*` 当作任务硬限制的准入请求均返回 `BLOCKED`。
3. **对外受管资源入口强制 `scope` 与 `required_tool`（`shared_memory.py` / `team_workspace.py`）**：
   - `SharedMemoryStore(..., require_scope=True)` 模式在省略 `scope` 或 `required_tool` 时直接落盘 `permission_rejected` 审计并抛 `PermissionError`，零磁盘与账本副作用（默认 `require_scope=False` 保留既有内部测试兼容）。
   - `TeamWorkspace` 的 `scoped_claim_artifact`、`scoped_write_artifact`、`scoped_read_artifact` 默认绑定固定工具名并强制校验非空 `required_tool`（显式传 `None` 或空串记 `missing_required_tool_rejected` 并拒绝），并新增 `scoped_reconcile_artifact`。
4. **历史第二轮 `general_runtime audit` 说明**：此前 `04fa496` 实机运行因 `permission_boundary.py` 在后续开发中扩展而不再匹配启动时源码摘要，属于版本锁正常保护，保留历史失败记录、不放宽原审计逻辑。

### 8.2 对 Codex `4b60426` / `6f12e76` 的版本绑定独立复审结论

- **审查对象与 SHA-256（只读核查，未修改任何 Codex 文件）**：
  - `multi_harness/admission.py`：`f1045670ac6183850996003ed1816a3f6d3d9ea83cddde57969977449e2c4bcb`
  - `multi_harness/coordination.py`：`e66c65acdde5301f077639302476c77173f1876dbf9912461f323ee8fb4bff72`
  - `multi_harness/general_runtime.py`：`4693a4d8207980b0836a856244c1707d98f2bf4a673a0f618ef15285fb38a8ba`
  - `multi_harness/project_mailbox.py`：`ebb1e59dd0231e689865412422155a823a205ea5c03cc9ca1c51e60aba4238f6`
  - `multi_harness/team_review.py`：`f3abe0d77d616198ed9676d2e5d2ad57172c07e1047b7ea4da6027ad3de4813f`
  - `multi_harness/runtime.py`：`ffa83189f14673e63be133b11e6d394694777b57a66804fa84632066d9f0fe9f`
  - `tests/test_admission.py`：`ae10325d0dd020acfb2e93d888c929486d168fd797d9fad664f570dd89fed540`
- **前序修复复验 PASS**：
  - `bf89da5` / `4b60426`：`managed_reviews` 改用 `(task, review_id)` 复合主键与 `_review()` 关联 `tw_reviews`/`sm_artifacts`/`sm_revisions`/磁盘 SHA-256 核验，返工多版本验收与非自审检查均通过 `tests/test_admission.py`（18/18 PASS）；
  - `b6f33a8` + `4b60426`：原生探测移出 SQLite 写事务、回滚使用 `SAVEPOINT` + `after_transaction` 持久审计、撤销/完成任命缺失明确抛出 `Denied("stale appointment")`。
- **本轮独立审查新发现（含可复现反例，供 NEXT-CODEX 评估修复）**：
  1. **[HIGH-1] `multi_harness/coordination.py:137-156, 259, 293`：开启 `policy.check_live` 时 `send_from_active()` 触发事务嵌套自锁**：
     - `send_from_active` 先进入 `with self._checked(message_id, "send"):`（开启 SQLite 写事务），随后调用 `_enqueue`，后者再次进入 `with self._checked(task, "enqueue"):`。当 `policy.check_live` 非空时，`operation == "enqueue"` 命中第 143 行 `require(not self.db.in_transaction, "live check requires standalone transaction")`，**在合法 `send_from_active` 链路中 100% 失败**。
     - 可复现验证：已于临时库用 `Admission` + 设置 `adm.check_live` 复现，调用 `c.send_from_active(...)` 抛出 `Denied: live check requires standalone transaction`（`tests/test_admission.py` 中 `test_active_mailbox_token_and_scope` 未设置 `check_live` 因此未覆盖此路径）。
  2. **[MEDIUM-1] `multi_harness/general_runtime.py:479-485` 与 `multi_harness/project_mailbox.py:258, 266`：分页审计下标假设与 `page` 布尔类型边界**：
     - `general_runtime.audit()` 未先校验 `len(calls) >= len(pages)`（缺页直接抛 `IndexError`），且按固定下标 `calls[index]` 匹配，若模型在读页之间合法穿插一次 `list_workers` 将被误判。
     - `project_mailbox.get_message(page)` 未校验 `type(page) is int`（`bool` 是 `int` 子类，`page=False`/`True` 可绕过整型检查）；另建议在真实加载前核对 Antigravity `transcript.jsonl` 对 ~3048 字节 `GENERIC` 结果是否触发截断。
  3. **[MEDIUM-2] `multi_harness/project_mailbox.py:132-133` + `multi_harness/team_review.py:40`：`loader_ready()` 单文件摘要覆盖面不足**：
     - `loader-*.json` 仅记录 `project_mailbox.py` 单文件 SHA-256；若仅修改 `admission.py` 或 `coordination.py` 而不修改 `project_mailbox.py`，`loader_ready()` 会误判旧的常驻 MCP 子进程已就绪。建议记录 `project_mailbox.py`、`admission.py`、`coordination.py` 等核心依赖集合摘要。
  4. **[LOW-1] `multi_harness/admission.py:173`**：`Admission.restore()` 在 `managed_plan` 缺失匹配 `approval` 时元组解包抛 `ValueError` 而非 `Denied`，且未交叉校验 `managed_plan.project`。

### 8.3 最新验证结果与当前阻塞状态

| 检查项 | 命令 | 退出码 | 结果摘要 |
| --- | --- | --- | --- |
| AG + Codex 准入联合套件 | `.local/mcp-venv/bin/python -m unittest tests/test_permission_boundary.py tests/test_shared_memory.py tests/test_team_workspace.py tests/test_managed_permissions_c05.py tests/test_admission.py -v` | `0` | **42/42 PASS**（`0.823s`） |
| 全量单元测试回归 | `.local/mcp-venv/bin/python -m unittest discover -s tests -q` | `0` | **195/195 PASS**（`19.373s`） |
| 既有 P3 原生通信只读审计 | `.local/mcp-venv/bin/python -m multi_harness.native_audit` | `0` | `PASS: native history, receipts, tool calls and mailbox events` |
| 既有 AG C06 故障恢复审计 | `.local/mcp-venv/bin/python -m multi_harness.ag_fault_recovery audit --run-dir .local/REF-063` | `0` | `status="PASS", attempts=2` |
| 既有 AG C02 接管只读审计 | `.local/mcp-venv/bin/python -m multi_harness.ag_closeout audit --run-dir .local/REF-017` | `0` | `status="PASS", human=0, attempts=1` |
| 新版 `mh_team` 加载状态 | `.local/mcp-venv/bin/python -c 'from multi_harness import team_review; print("loader_ready:", team_review.loader_ready())'` | `0` | `loader_ready: False`（Antigravity 尚未重载新版 `mh_team`） |

- **当前阻塞与收口条件**：
  1. `team_review.loader_ready()` 为 `False`：需要用户在 Antigravity 客户端重新加载项目/MCP 以启动新版 `multi_harness.project_mailbox`（支持分页 `get_message`）；
  2. 两次实机授权窗口均已用完并关闭（未决 `0`），需要用户批准新的独立实机运行窗口与预算；
  3. 需 `NEXT-CODEX` 评估上述 `[HIGH-1]`（`check_live` + `send_from_active` 事务自锁）等审查意见；待双端实机双向验证、最终版本交叉复审与总控合账后，方可正式放行 C07 并推进 P4 A07–A10 实机验收。

