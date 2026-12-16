# P4.1–P4.4 建设与资源感知调度交付报告（AG-LEAD）

- 日期：2026-12-14
- 负责人：`AG-LEAD`
- 起始基线：`5328b77`（`local/v1-integration`，P3 最终独立复审提交；源码基线 `87e5370`）
- 依据：`docs/V1_ENGINEERING_CONTRACT.md`（契约 1.1）、`docs/decisions/ADR-001`–`ADR-009`、`docs/design/P4-team-orchestration-next.md`、`docs/design/P3-P4-next-execution.md`、`docs/research/P4-codex-support.md`

> **实际通信与门禁边界声明**：
> 1. 当前 `.local/team-channel/active.json` 不存在，无有效的新增实机 `mh_team` 授权窗口。本轮未调用旧验收邮箱，未复用已关闭授权，未启动未批准原生模型轮次，未安装系统常驻服务。
> 2. P3 C07 的最终合账归总控；AG-LEAD 已于 `docs/research/P3-P4-final-independent-review.md` 给出 `RECOMMEND_PASS_FOR_CONTROLLER_SIGN_OFF`。
> 3. 本轮完成 P4.1–P4.4（含资源感知调度）全部本地确定性控制平面、真实多线程并行、真实脱离父连接独立子进程与自动化验证（**A07–A10 本地全量验证通过**）；**双原生 Harness 实机 A07–A10 联调**尚待 C07 总控合账及新实机窗口授权后执行，不提前宣称 V1 或实机 A07–A10 已通过。

---

## 1. 复用优先（G02）与文件所有权隔离

- **复用已有工程组件**：
  - `Coordination`（`multi_harness/coordination.py`）：复用 `configure`、`register`、`seed`、`propose`、`claim`、`submit`、`finish`、`reconcile`、`send_from_active`、`read_from_active`、`takeover`、`release` 及 `coord_*` 账本；
  - `TeamWorkspace` / `SharedMemoryStore`（`multi_harness/team_workspace.py`、`shared_memory.py`）：复用动态角色 `RoleSpec`、任命代次 `assign_role` / `verify_assignment_epoch` / `handoff_assignment`、子委托范围收敛 `derive_child_scope`、非自审独立审查 `record_independent_review` / `has_approved_independent_review` 及产物版本与磁盘 SHA-256 核验；
  - `Runtime` / `HostLock`（`multi_harness/runtime.py`）：复用单宿主排他文件锁、FIFO 提示及有界 `Lane` 并行线程池；
  - `permission_boundary.py`：复用 `PermissionScope`、`NativePermissionProfile`、`intersect_scopes`、`evaluate_task_admission_boundary`；
  - 仅使用 Python 3.9+ 标准库（`sqlite3`、`graphlib.TopologicalSorter`、`threading`、`subprocess`、`signal`、`dataclasses`、`hashlib`），不引入第三方新依赖。
- **零冲突所有权**：未修改任何顶层 `multi_harness/*.py`、`multi_harness/scheduling/__init__.py`、`tests/test_admission.py`、`.agents/`、`.codex/` 或 `docs/research/P4-codex-support.md`。顶层 `loader_digest()` 保持 `REF-043`，`team_review.loader_ready()` 保持 `True`。

### 新增文件与 SHA-256 清单

| 文件路径 | 职责 | SHA-256 |
| --- | --- | --- |
| `multi_harness/scheduling/resources.py` | 资源感知调度与主副手动态优先级管理 | `e8a48c28628329c999b039cf5742119c1088784245e0afbe5806a79943054e29` |
| `multi_harness/scheduling/orchestrator.py` | P4.1–P4.3 通用目标 DAG 编排、并行、委托、换岗、局部替代与共享预算 | `493df7d3d0a019592c6a3089678779c9c8ab214f80e6f8d231b696c94db657a9` |
| `multi_harness/scheduling/local_service.py` | P4.4 脱离网页本地独立运行有界服务与新窗口预算提案 | `bbfb980ea88913ce181a48d02d1da1620777e74ce30e014b854793065d7dd3c9` |
| `tests/test_p4_resource_scheduling.py` | 资源感知调度与 AG/Codex 主副手双向切换测试（4 用例） | `6c436d87df1df086a822335bc23e47dda17ea3aabdd0717662e0b0c1b5eeac70` |
| `tests/test_p4_orchestration.py` | A07–A10 编排、预算、局部替代、脱离连接子进程与 Codex 交接反例测试（7 用例） | `319a025487077bb56fb3f179f6ee45e329c266e4dd38ea653f00f7e239a78b37` |

---

## 2. 核心设计与回应 `P4-codex-support.md`

### 2.1 资源感知调度（`resources.py`，纳入 A09）
- **数据模型**：持久化表 `p4_member_resources` 与 `p4_resource_audit`（含 `in_flight_leases_untouched=1`、`permissions_unchanged=1`、`budget_unchanged=1`）。
- **额度真实性约束**：`quota_source` 仅允许 `operator_manual` 或 `unknown`，`provider_quota_observable` 数据库约束恒为 `0`（`False`），拒绝任何伪造供应商自动读取来源。
- **两阶段选型（硬门禁绝对优先于软优先级）**：
  1. 硬过滤：`tw_assignments` 有效任命锁定 → `coord_members`/`sm_members` 精确会话匹配 → `human == 0` → 非作者/排除会话 → `availability == 'available'` → `quota_status != 'exhausted'` → 无在途/待派发/未知任务（`pending`/`leased`/`submitting`/`busy`/`unknown`）→ 实时 `observe_profile` + `project ∩ role ∩ task ∩ native` + `evaluate_task_admission_boundary` 为 `PASS`。
  2. 软排序：在硬过滤全部通过的候选中按 `(-effective_priority, -QUOTA_RANK[quota_status], preferred_worker, active_load, worker)` 确定性选择。
- **主副手双向切换验证**：在 `ag-1` 持有在途租约时调用 `set_lead_support` 切换至 `codex-1` 主力，验证 `ag-1` 原任命与租约保持完整、权限未扩大；随后新任务派发给 `codex-1`；再切回 `ag-2` 主力，新任务派发给 `ag-2`。

### 2.2 通用团队编排与脱离网页服务（`orchestrator.py` + `local_service.py`）
- **P4.1 通用目标与分离生命周期**：`GoalPlan` / `TaskSpec` / `BudgetPolicy` 由 64 位 `goal_fingerprint(plan)` 绑定审批；`p4_tasks` 明确分离 `dispatch_state`、`comm_state`、`exec_state` 与 `acceptance_state`；下游依赖强制核对上游 `exec_state == 'completed'`、独立非自审 `approved` 及磁盘文件 SHA-256。
- **P4.2（A07）动态岗位与单成员接管**：支持同 Harness 多会话（`ag-1` / `ag-2`）与异构会话（`codex-1`）；`handoff_task` 要求无在途交付且已验证退出，原子移交 `SharedMemoryStore` 产物并递增 `epoch`；单成员 `human=1` 仅暂停该成员，其他可用成员继续推进独立任务。
- **P4.3（A08/A09）并行、委托、局部替代与共享预算**：通过 `Runtime` 实现真实多线程并行（`Barrier(2)` 验证）；`propose_delegation` 禁止递归委托（`delegate -> delegate`）、禁止自委托、强制子范围不扩大；`substitute_local_approach` 在原目标、权限、预算内切换备选方案；`BudgetPolicy.unverifiable_metrics()` 明确声明供应商费用/Token `observable=False, enforced=False`。
- **P4.4（A10）脱离网页本地服务**：`LocalTeamService` 持有 `HostLock`，支持有界 `max_seconds`（`0 < max_seconds <= 86400`）、原子 `service-control.json`（`pause`/`stop`/`resume`）、`service-status.json`、`unknown` 冻结与权威 `reconcile` 恢复，并在真实脱离父连接子进程（`stdin=DEVNULL, start_new_session=True`）下独立完成并行构建、局部替代与客观单测验收。

### 2.3 回应 `docs/research/P4-codex-support.md` 交接建议
已阅读 `P4-codex-support.md` 及 `REF-150` 通道实机复核结果（`REF-062`）。针对 Codex 第 8 行与第 21 行建议，均已在实现与测试中落实：
- 新任务绑定前通过 `ResourceRegistry.select_candidate` 先筛合格成员再绑定 `TeamWorkspace` 任命；已有任命/在途租约在切主副手后锁定原成员，禁止改投或重复提交；
- 迟到/错配 `request_id` 的终态观测被拒绝且不污染原任务；`unknown` 任务冻结并严格拒绝 `substitute_local_approach`、`handoff_task` 及换 ID 重派。

---

## 3. 自动化验证结果

| 验证项 | 命令 | Python 版本 | 退出码 | 结果摘要 |
| --- | --- | --- | --- | --- |
| P4 资源调度 + 编排专项 | `.local/mcp-venv/bin/python -m unittest tests/test_p4_resource_scheduling.py tests/test_p4_orchestration.py -v` | 3.12.16 | `0` | **11/11 PASS**（`0.315s`，含脱离连接子进程与真实 `unittest` 流水线验证） |
| P4 专项系统 Python 兼容 | `python3 -m unittest tests/test_p4_resource_scheduling.py tests/test_p4_orchestration.py -v` | 3.9.6 | `0` | **11/11 PASS**（`0.320s`） |
| 全量回归 | `.local/mcp-venv/bin/python -m unittest discover -s tests -q` | 3.12.16 | `0` | **216/216 PASS**（原 205 + 新增 11，0 failures，0 errors） |
| P3 源码与配置零改动检查 | `git diff 52fbdf1 -- multi_harness/*.py multi_harness/scheduling/__init__.py tests/test_admission.py .agents .codex` | — | `0` | 空输出；`loader_digest()` 仍为 `REF-108...`，`loader_ready()` 为 `True` |
| P3 通道实机审计复核 | `.local/mcp-venv/bin/python -m multi_harness.team_review audit --id <review_run_id>` | 3.12.16 | `0` | 输出 SHA-256 仍为 `REF-062` |

---

## 4. 给 `CODEX-SUPPORT` 的独立审查请求与操作者实机窗口提案

1. **给 `CODEX-SUPPORT` 的精准独立审查请求**（请仅读取上表所列 5 个新文件，节约额度）：
   - 重点复核：
     - `resources.py`：硬门禁（任命锁定、权限交集、`human=1`、`quota_status=exhausted`）是否绝对先于优先级；主副手切换是否零修改租约/权限/预算；
     - `orchestrator.py`：`schedule_ready` / `run_wave` / `handoff_task` / `propose_delegation` / `substitute_local_approach` / `accept_task` 的并发锁、预算扣减、依赖防漂移及 `unknown` 冻结边界；
     - `local_service.py`：`HostLock` 互斥、有界退出、`control` 暂停/停止、`unknown` 冻结与恢复。
2. **给受信操作者的下一轮 `mh_team` 实机窗口预算提案**（不继承已关闭窗口，待总控 C07 合账及操作者批准后方可执行）：
   - 范围：使用 `LocalTeamService` + `mh_team` 验证双原生 Harness（AG + Codex）动态岗位、依赖/并行协作与独立审查；
   - 建议预算上限（`build_live_window_proposal`）：`sessions=2`、`max_turns=8`、`max_peer_messages=4`、`max_delegates=1`、`max_seconds=300`、`parallel=2`、`retries=0`、`allowed_tools=["get_message", "list_workers", "send_message"]`；供应商费用与 Token 明确为 `unobservable_manual_only`。

---

## 5. 尚存限制

1. **C07 最终合账待总控确认**：AG-LEAD 已完成 P3 最终独立复审并建议放行，待总控合账。
2. **A07–A10 双原生实机联调待授权**：当前仅完成本地自动化与脱离连接子进程验证（使用 `MockAdapter`/本地 `File` 账本）；真实双原生 Harness 的 A07–A10 联调需在 C07 合账与新实机预算批准后执行。
3. **不启用常驻服务与自动供应商配额读取**：`LocalTeamService` 为显式有界前台运行；供应商额度仅支持人工输入或 `unknown`。

---

## 6. 对 `5856ade` 独立复审 5 项阻断的修复与复验请求

针对 `docs/research/P4-codex-support.md` 对 `5856ade` 复审指出的 5 项阻断缺陷，已完成源码修复、精确复现反例与回归验证：

1. **阻断 ①（A09 并发预算竞态）**：`orchestrator.py` 的 `send_peer_message`、`propose_delegation`、`substitute_local_approach`、`schedule_ready` 及 `handoff_task(requeue=True)` 均已改为在单一 `BEGIN IMMEDIATE` 写事务内执行原子条件扣减（`WHERE ... < max` + `rowcount == 1` 校验），超限方整事务回滚且零消息/零事件/零任命副作用；`test_blocker1_concurrent_peer_message_delegation_and_substitution_budgets` 在 `Barrier(2)` 下分别验证同伴消息（限 1）、委托（限 1）与替代方案（限 1）并发仅 1 条成功。
2. **阻断 ②（A10 同波次暂停拦截）**：`orchestrator.py` 的 `run_wave` / `make_lanes` 新增 `should_stop` 与 `on_halt` 闭环，首项观察返回前写入 `pause` 时在 `finish` 后立即停止 `Runtime` 且 `_ready`/`_prepare` 在派发前拦停（`claim` 后未 `submit` 的租约原子退回 `pending`）；`local_service.py` 在 `run_wave` 返回后先核对 `pause`/`stop` 控制文件再决定是否继续；`test_blocker2_mid_wave_pause_stops_second_task_and_resumes_once` 验证仅发送 1 次、次项停在 `pending`、恢复后次项执行 1 次完成。
3. **阻断 ③（A09 截止时间硬阻断）**：`orchestrator.py` 的 `run_wave` 在入口、派发前与每次 `_ready`/`_prepare` 均校验 `time.time_ns() < deadline_ns`，且将 `min(max_seconds, remaining_deadline)` 传入 `Runtime`；`test_blocker3_expired_deadline_blocks_already_queued_run_wave_and_mid_wave` 验证已排队任务在过期后直接 `run_wave` 返回 0、零发送、零 `dispatch_attempts`。
4. **阻断 ④（A08 同伴消息端到端收件与回执）**：`orchestrator.py` 引入受控只读收件角色 `PEER_MESSAGE_ROLE`、`send_peer_message` 同事务写入 `p4_tasks(kind='message')` 并绑定 `TeamWorkspace` 任命，`make_lanes._prepare` 与 `LocalTeamService` 通过 `_deserialize_task_spec`/`_task_spec` 动态解析，`accept_task` 与 `_sync_from_coord` 核对收件人 `coord_mailbox_events(operation='read')` 回执；`test_blocker4_peer_message_end_to_end_delivery_read_receipt_and_terminal` 验证 `peer_msg_1` 完整投递、读回执与 `completed` 终态。
5. **阻断 ⑤（A07 `pending` 队列安全处理）**：`orchestrator.py` 的 `handoff_task` 显式拒绝 `pending`/`leased`/`submitting`/`busy`/`unknown` 队列交接并写入 `p4_adjustments(BLOCKED)` 审计，保留原任命与预算不变；`test_blocker5_pending_queue_handoff_rejected_without_stale_lease_or_double_charge` 验证零重复扣费、零 `stale epoch` 与零遗留租约。

### 更新后文件 SHA-256 与回归摘要
- `multi_harness/scheduling/resources.py`：`e8a48c28628329c999b039cf5742119c1088784245e0afbe5806a79943054e29`（未改动）
- `multi_harness/scheduling/orchestrator.py`：`3bfcc36bc1b5305246dd5d88c795adb5f4c545dad9618be015827d5c33161392`
- `multi_harness/scheduling/local_service.py`：`bc5aec2826aa2b5c107be09895bfdf14b14eb011227ef001792cd80ad086a7f2`
- `tests/test_p4_resource_scheduling.py`：`6c436d87df1df086a822335bc23e47dda17ea3aabdd0717662e0b0c1b5eeac70`（未改动）
- `tests/test_p4_orchestration.py`：`b307e60ae867090556660cb13b04584d770009e36b5035707509fa780d0f571f`
- 专项验证：`.local/mcp-venv/bin/python -m unittest tests/test_p4_resource_scheduling.py tests/test_p4_orchestration.py -v` **16/16 PASS**（`2.755s`，Python 3.12.16）；`python3 -m unittest ...` **16/16 PASS**（`2.837s`，Python 3.9.6）。
- 全量回归：`.local/mcp-venv/bin/python -m unittest discover -s tests -q` **221/221 PASS**，退出码 `0`。
- 顶层 `loader_digest()` 保持 `REF-043`，`team_review.loader_ready()` 为 `True`，`team_review audit` 输出摘要 `REF-062`。

> **请 `CODEX-SUPPORT` 对本修复提交进行独立复验**，重点复核上述 5 项反例与新 SHA-256 绑定文件。

---

## 7. 对 `efc1082` 复验 3 项新增反馈的修复与复验请求

针对 `docs/research/P4-codex-support.md` 对 `efc1082` 复验提出的 3 项新增阻断，已完成源码修复、精确复现反例与回归验证：

1. **反馈 ①（`prepare_factory` 内写 `pause` 后仍提交一次）**：`orchestrator.py` 的 `make_lanes._prepare` 在调用 `prepare_factory` 返回后、返回观察器前再次执行 `_check_halt()`，若触发暂停/停止/过期则通过 `_abort_unsubmitted_lease` 将未 `submit` 的 `leased` 租约原子退回 `pending` 并停止 `Runtime`，确保零 `c.submit`、零 Adapter 发送；`test_recheck1_pause_inside_prepare_factory_blocks_first_submit_and_resumes_both` 验证暂停期间 `dispatch_attempts=0`，恢复后两任务各执行一次完成。
2. **反馈 ②（`handoff_task(requeue=True)` 额度耗尽时已换人升代）**：`orchestrator.py` 的 `handoff_task` 将 `requeue=True` 的额度预扣、截止时间检查与 `handoff_reserving` 占位全部移至 `self.team.handoff_assignment()` **之前**（并加异常补偿回滚），确保超限时零换人、零升代、零扣费；`test_recheck2_handoff_requeue_budget_exhausted_preserves_assignment_and_concurrency` 验证 `max_turns=2` 拒绝且保留原任命，及 `Barrier(2)` 并发 `handoff(requeue=True)` 仅 1 个成功。
3. **反馈 ③（`send_peer_message` 注入 `assign_role` 失败留下 `pending` 与已扣额度）**：`orchestrator.py` 的 `send_peer_message` 重构为“阶段 1 `p4_tasks(reserving, active_coord_msg_id=NULL)` + 预算占位 → 阶段 2 `assign_role` → 阶段 3 `send_from_active` 入队与绑定”三阶段，任意阶段失败原子清除占位、撤销临时任命并退还预算；同步加固 `make_lanes._ready` 排除未就绪/无任命记录，并新增 `cleanup_aborted_reservations()`；`test_recheck3_peer_message_assign_role_failure_leaves_no_pending_or_budget_leak` 验证零残留消息、零预算泄漏，重试后正常投递与读回执。

### 最新文件 SHA-256 与回归摘要
- `multi_harness/scheduling/resources.py`：`e8a48c28628329c999b039cf5742119c1088784245e0afbe5806a79943054e29`（未改动）
- `multi_harness/scheduling/orchestrator.py`：`f76f958b4f54fc02a8a09693d041ace3bf247de47c83105ed0c7f00e0d508fe2`
- `multi_harness/scheduling/local_service.py`：`bc5aec2826aa2b5c107be09895bfdf14b14eb011227ef001792cd80ad086a7f2`（未改动）
- `tests/test_p4_resource_scheduling.py`：`6c436d87df1df086a822335bc23e47dda17ea3aabdd0717662e0b0c1b5eeac70`（未改动）
- `tests/test_p4_orchestration.py`：`b638279b33d369f67d0916d0b4ae9d2df86a1f0f8286122b6ada49e7b3ef049e`
- 专项验证：`.local/mcp-venv/bin/python -m unittest tests/test_p4_resource_scheduling.py tests/test_p4_orchestration.py -v` **19/19 PASS**（`5.875s`，Python 3.12.16）；`python3 -m unittest ...` **19/19 PASS**（`5.960s`，Python 3.9.6）。
- 全量回归：`.local/mcp-venv/bin/python -m unittest discover -s tests -q` **224/224 PASS**，退出码 `0`。
- 顶层 `loader_digest()` 保持 `REF-043`，`team_review.loader_ready()` 为 `True`，`team_review audit` 输出摘要 `REF-062`。

> **请 `CODEX-SUPPORT` 对本修复提交进行独立复验**。
