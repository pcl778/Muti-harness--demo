# P3 Antigravity 原生接入、跨 Harness 协作与独立可靠性验收报告

- 日期：2026-12-14
- 基线提交：`0a7e09a`（`local/v1-integration`）
- 契约与决策依据：`docs/V1_ENGINEERING_CONTRACT.md`（1.0-baseline）、`ADR-001` 至 `ADR-008`、`docs/design/P3-runtime-integration.md`
- 角色定位：Antigravity 原生 Harness 接入工程师、通信协作成员及独立可靠性审查者

---

## 1. 当前原生接入状态

1. **专用项目 Sidecar 与作用域校验**：
   - 本仓库专用 Sidecar 桥接进程运行正常，`ready.json` 报告 `ready: true`、`agentapi_available: true`、`native_address_present: true`、`native_project_present: true`。
   - 实测 `get-conversation-metadata` 返回 `response.conversationMetadata.metadata`，包含 `projectId`、`workspaceUris`、`rootConversationId`、`parentConversationId` 等字段，不包含明确的执行中状态字段（与 `AntigravityAdapter.status()` 返回 `"unknown"` 的保守策略一致）。
2. **项目级 MCP 配置（`.agents/mcp_config.json`）**：
   - 工作区已同时声明 `mh_acceptance_mailbox`（旧隔离验收邮箱）与 `mh_p3_mailbox`（`multi_harness.coordinated_mailbox`），均绑定项目内隔离 Python 3.12 环境与 `list_workers / send_message / get_message` 白名单，全局配置未修改。
   - 本机 MCP schema 缓存已生成 `mh_p3_mailbox/` 下的三个工具定义；接收端新原生会话已实测调用 `mcp_mh_p3_mailbox_list_workers` 并成功返回（空列表，因当时尚未入队消息），证明项目级 `mh_p3_mailbox` 已可被原生模型发现并调用。
3. **Stop Hook 与 Transcript 关联**：
   - 项目 `.agents/hooks.json` 挂载的隔离 Stop Hook 正常落盘事件至 `.local/ag-stop-events/`，仅保留 `event_id`、`session_id`、`execution_num`、`fully_idle`、`termination_reason`、`continuation_active`、`input_sha256`、`observed_ns`，不落盘原始提示词、路径或错误正文。
   - 实测原生 `transcript.jsonl` 中的 `PLANNER_RESPONSE.tool_calls` 记录包含 `name` 与 `args`；其中 `args` 的字符串参数值被原生序列化为 JSON 字符串（例如 `"\"codex\""`）。

---

## 2. 实际修复与增强内容（仅限 Antigravity 归属模块）

未修改任何 Codex 归属模块（`runtime.py`、`coordination.py`、`dispatch.py`、`coordinated_mailbox.py` 等）。

1. **`multi_harness/stop_hook.py`**：
   - `observation()` 对 `workspacePaths` 中的 `Path(p).resolve()` 增加 `OSError` 防护，避免损坏或循环 symlink 抛出未捕获异常；对非空 `rootConversationId` 严格执行 UUID 解析与等于 `conversationId` 的校验。
   - 新增 `load_events(directory)`：只读加载并按 `(observed_ns, event_id)` 排序，拒绝目录 symlink，跳过 `.tmp`、symlink 与非标准 UUID 文件。
2. **`multi_harness/antigravity.py`**：
   - 新增冻结数据类 `ToolCallObservation` 与 `_decode_tool_args()`，在保留既有 `TranscriptCursor`（设备号、inode、偏移量、128 字节 SHA-256 锚点、半行保护）的前提下，新增 `AntigravityAdapter.read_observations()` 同步提取消息与 `PLANNER_RESPONSE.tool_calls`。
   - `read_page()` 重构为调用 `read_observations()`，对外签名与行为完全向后兼容。
   - 新增只读诊断方法 `FileBridge.inspect_request(request_id)`，在不修改任何文件、不重放请求的前提下返回 `unknown_request / intent_only / in_flight_inbox / in_flight_processing / completed / rejected / failed / outcome_unknown`。
3. **`multi_harness/ag_completion.py`**：
   - 新增 `AntigravityActivity` 枚举与 `classify_turn_state()`，严格区分 `BUSY`、`TURN_ENDED_WAITING_PEER`、`TURN_ENDED_IDLE`、`TURN_FAILED`、`TURN_INTERRUPTED`、`HUMAN_TAKEOVER`、`UNKNOWN_FROZEN`，不把单轮 Stop 等同为 P4/P5 整体任务验收。
   - 新增 `NativeMcpCorrelation` 与 `correlate_mcp_evidence()`，强制校验原生 `tool_calls`（精确 `mcp_<server>_get_message/send_message`、参数 `message_id` 与 `delivery_token`）、`coord_mailbox_events`（`operation`、`body_sha256`、原生会话）、`dispatch_attempts(state='accepted')` 与 `CorrelatedStop(status='completed')` 四维证据。
   - 新增 `AntigravityLaneObserver` 与 `build_antigravity_lane()`，将 `attach_antigravity`、防人类输入覆盖检查（检测到未预期 `USER_INPUT` 时 `ready()` 失败关闭）、`FileBridge.reconcile`、`load_events` 与 `correlated_stop` 接入 `Runtime.Lane`。
4. **测试覆盖**：
   - 扩充 `tests/test_stop_hook.py`、`tests/test_adapter.py`、`tests/test_ag_completion.py`。
   - 新增 `tests/test_ag_p3_integration.py`：覆盖 `Runtime + build_antigravity_lane + 真实 coordinated_mailbox stdio MCP 服务 + stop_hook` 闭环、故障注入以及对 Codex 模块审查缺陷的可复现测试。

---

## 3. 开源技术复用与拒绝理由

依据 `docs/V1_ENGINEERING_CONTRACT.md` G02 与 `docs/research/P3-runtime-reuse-input.md`：

| 候选方案 | 核查状态 | 采用/借鉴部分 | 拒绝部分及理由 |
| --- | --- | --- | --- |
| **Open Agent Bridge** | 已核查公开 README 与部分源码路径记录 | 会话路由绑定、`delivery_token` 请求关联与 ACK 思想 | 拒绝直接引入其 Node/WS 运行时及非公开 `agy` CLI 内部接口；保留已验证的 App Sidecar 与 `TranscriptCursor` |
| **GoogleCloudPlatform/scion** | 已核查公开概念文档 | `Phase/Activity` 分离思想：`idle`、`blocked`（等待同伴）、`waiting_for_input` 与 `task_completed` 解耦，落地为 `AntigravityActivity` | 拒绝引入其容器编排 Hub 与容器生命周期管理；V1 保持单机轻量桌面原生会话 |
| **AWS CLI Agent Orchestrator** | 已核查 `inbox_service.py`、`event_bus.py` 与 Apache 2.0 许可记录 | 每 worker 串行 lane、CAS 投递与事件唤醒 + 周期补偿模式 | 拒绝复制其 tmux/terminal 输入语义与独立服务框架 |
| **OpenAI Symphony** | 已核查 `SPEC.md` 草案记录 | 单一权威控制平面、周期核对与有界并发 | 拒绝其自动重试未知副作用，坚持 `unknown` 冻结与人工/独立核对 |
| **iOfficeAI/AionUi** | 仅检索到公开 Team MCP 概念摘要（未逐行审计源码） | 确认 MCP 异步邮箱 + 任务板解耦方向与当前方向一致 | 因未逐行审计源码及许可证细节，不引入其代码或运行时 |
| **本地基线复用** | 直接复用仓库既有组件 | `sqlite3`、官方 `mcp` Python SDK、`SessionGuard`、`Coordination`、`Dispatcher` | 不新建第二套消息队列或状态存储 |

---

## 4. 与 Codex 的实际协作过程

1. **当前通信路径说明**：
   - 本轮协调过程中，`exchange.sqlite` 中已完成 `host / codex / antigravity` 成员注册，但截至报告撰写时 `coord_tasks`、`messages`、`dispatch_attempts`、`coord_mailbox_events` 仍为空（尚未启动实际跨 Harness `mh_p3_mailbox` 双向收发）。
   - 因此，本轮 Antigravity 向 Codex 提交的独立审查意见与接口协同建议通过项目内私有文件 `.local/p3-delivery/antigravity-review-handoff.md` 交接；**已明确标明其为共享文件交接，不是原生 MCP 通信**。
2. **协作内容**：
   - 确认双方文件所有权严格隔离，无并发写冲突。
   - 向 Codex 提供 `Runtime`、`Coordination`、`dispatch.notification` 与 `coordinated_mailbox` 的 8 项审查发现、复现测试与建议验收条件。

---

## 5. 原生 MCP 工具调用与消息关联证据

1. **实机独立发现证据（已验证）**：
   - 新接收端原生 Antigravity 会话在项目工作区内调用 `mcp_mh_p3_mailbox_list_workers`，`transcript.jsonl` 存在对应 `PLANNER_RESPONSE.tool_calls` 与 `GENERIC` 完成记录，且 `.local/ag-stop-events/` 落盘了对应的 `fully_idle=True, termination_reason="NO_TOOL_CALL"` Stop 事件。
2. **Runtime + 真实 stdio MCP + AntigravityLaneObserver 集成证据（已验证，使用模拟 Sidecar）**：
   - 在 `tests/test_ag_p3_integration.py` 中，通过真实 `multi_harness.coordinated_mailbox` stdio 子进程完成 `root-task -> codex-q-1 -> ag-reply-1` 三跳闭环，`correlate_mcp_evidence()` 对 Antigravity 侧的 `read` 与 `send` 操作均返回 `verified=True`。
3. **真实双原生客户端 `mh_p3_mailbox` 自动收发闭环（已核对通过）**：
   - 本机 `.local/p3-delivery/runtime.sqlite` 已完成全部 3 条 `coord_tasks`（均达 `completed`）、3 条 `messages`（均达 `acknowledged`）、3 条 `dispatch_attempts`（均达 `accepted`）与 5 条 `coord_mailbox_events`：
     - `root`（`host -> codex`，`request_id=REF-109`）：Codex `read`（`body_sha256` 前缀 `REF-110`），`native_turn_id` 与 `terminal_candidate`（`native thread/read`, `completed`）匹配。
     - `codex-recovery-REF-111-01`（`codex -> antigravity`，`request_id=REF-112`）：Codex `send` 与 Antigravity `read` 的 `body_sha256` 均为 `REF-113...`（正文为 Codex 自主提出的运行时崩溃恢复技术问题）；Antigravity 原生 `transcript.jsonl` 记录真实调用 `mcp_mh_p3_mailbox_get_message`、`mcp_mh_p3_mailbox_list_workers`；Stop Hook 落盘 `event_id=REF-114`（`fully_idle=True`, `termination_reason=NO_TOOL_CALL`）。
     - `antigravity-recovery-REF-115-01`（`antigravity -> codex`，`request_id=REF-116`）：Antigravity 原生 `transcript.jsonl` 记录真实调用 `mcp_mh_p3_mailbox_send_message` 自主回复三态恢复判定方案，`send` 与 Codex 自动唤醒后的 `read` 的 `body_sha256` 均为 `REF-117...`；3 条任务均终态为 `completed`。
   - 使用 `correlate_mcp_evidence()` 对 Antigravity 侧 `read`（`codex-recovery-REF-111-01`）与 `send`（`antigravity-recovery-REF-115-01`）执行四维关联审计，均返回 `verified=True, reasons=()`。

---

## 6. 对 Codex 模块的独立可靠性审查发现

针对 `runtime.py`、`coordination.py`、`dispatch.py`、`coordinated_mailbox.py` 的代码审查与复现验证结果如下：

1. **[HIGH-1] 单 lane 异常触发全局停止（`multi_harness/runtime.py:189-192`）**：任一 lane 抛出异常即调用 `self.request_stop()`，导致健康的兄弟 lane 被提前终止观察并滞留在 `busy`（恢复时冻结为 `unknown`）。已在 `tests/test_ag_p3_integration.py` 中复现。
2. **[HIGH-2] 长轮次缺少租约续期与等待态区分（`multi_harness/runtime.py:130-149`）**：`_lane()` 未在执行期间按心跳调用 `c.renew()`，且调度器无法区分“轮次结束但等待同伴回复”与“整体任务结束”。
3. **[HIGH-3] `submit()` 与 `takeover()` TOCTOU 竞态及 DB/Guard 分裂（`multi_harness/coordination.py:371-380, 444-452`）**：`submit()` 在 Tx2 释放后、锁外调用 `guard.submit()`；并发 `takeover()` 仅在事务外调用 `guard.request_takeover()`，存在接管后仍发出原生 RPC 或 DB 与内存 Guard 不一致窗口。
4. **[HIGH-4] `finish()` 拒绝过期租约的已验证终态及事务内污染 Guard（`multi_harness/coordination.py:495-503, 382-391`）**：若原生轮次略微超出 `until_ns`，已获得的合法 `TerminalEvidence`/`CorrelatedStop` 会被 `_owned(..., "busy")` 拒绝；且 `finish()` 与 `release()` 在 `_tx()` 提交前修改 `guard` 内存状态。
5. **[HIGH-5] 达重试上限后永久死锁在 `unknown`（`multi_harness/coordination.py:533-536`）**：`dispatch_attempts >= 2` 时 `reconcile(result="not_delivered")` 直接抛 `RuntimeError("retry limit reached")`，任务永久滞留 `unknown` 并锁死 `coord_owner` 唯一索引。已在 `tests/test_ag_p3_integration.py` 中复现。
6. **[MEDIUM-1] 人工接管期间拒绝同伴入站消息（`multi_harness/coordination.py:251`）**：`_enqueue()` 禁止向 `human=1` 成员写入新消息，建议允许入队为 `pending` 而仅阻塞 `claim()`/`submit()`。
7. **[MEDIUM-2] `dispatch.notification()` 缺少目标 MCP server 提示（`multi_harness/dispatch.py:59-64`）**：工作区同时挂载 `mh_acceptance_mailbox` 与 `mh_p3_mailbox` 时，通用 `"bound mailbox get_message tool"` 易引起工具选择歧义。
8. **[MEDIUM-3] `coordinated_mailbox.py` 缺少 manifest symlink 校验与跨进程唤醒提示（`multi_harness/coordinated_mailbox.py:21, 50-59`）**：`db` 校验了 `is_symlink()` 而 `manifest` 未校验；子进程写库后 `Runtime` 仅靠 `poll_seconds` 补偿。

---

## 7. 回归测试、故障注入与状态总表

### 7.1 全量自动化回归与故障注入结果
- 执行命令：`.local/mcp-venv/bin/python -m unittest discover -s tests -q`
- 退出码：`0`
- 结果：**114/114 PASS**（耗时 `16.639s`，原 105 项 + 新增 9 项：Stop Hook `load_events`、Adapter `read_observations` 与 `FileBridge.inspect_request`、`classify_turn_state` 与 `correlate_mcp_evidence`、Runtime+`build_antigravity_lane`+真实 `coordinated_mailbox` stdio MCP 集成、意外人工输入阻塞 `ready()`、缺失 Stop 冻结 `unknown` 与防重放、Codex 单 lane 异常全局停机复现、Codex 重试上限卡死 `unknown` 复现）。

### 7.2 阶段验收状态总表

| 检查项 | 状态 | 依据 |
| --- | --- | --- |
| Antigravity 专用项目 Sidecar、Stop Hook、Transcript 完整性栅栏 | **PASS** | `tests/test_adapter.py`、`tests/test_stop_hook.py`、`tests/test_ag_completion.py` 与实机 Stop/Transcript 核对 |
| `mh_p3_mailbox`（`coordinated_mailbox`）项目级注册与原生工具发现 | **PASS** | `.agents/mcp_config.json` 与原生会话实测调用 `mcp_mh_p3_mailbox_list_workers` 发现 `codex` 并匹配 Stop 事件 |
| `AntigravityLaneObserver` + `Runtime` + 真实 stdio MCP 集成与四维关联校验 | **PASS** | `tests/test_ag_p3_integration.py`（使用模拟 Sidecar，非实机大模型） |
| 真实双端 `mh_p3_mailbox` 自动唤醒、收发、回复完整闭环（硬性完成定义 1–6） | **PASS** | `.local/p3-delivery/runtime.sqlite` 完成 3 条 `coord_tasks`（均 `completed`）、5 条 `coord_mailbox_events`，`correlate_mcp_evidence()` 对 `read`/`send` 均返回 `verified=True` |
| Codex Runtime/Coordination 独立审查与缺陷复现 | **PASS** | 已识别 8 项问题（5 项 HIGH、3 项 MEDIUM），2 项关键缺陷已通过单测复现并交接给 Codex |
| 真实原生进程强杀 / 断连 / 人工接管实机故障注入 | **NOT_RUN** | 当前故障注入覆盖集成单测与模拟 Sidecar；实机 `SIGKILL` 与真实客户端人工接管同步仍待单独运行 |
| P4 持久调度 / P5 端到端验收 / 合并 `main` | **NOT_RUN** | 严格按 P2 → P3 → P4 → P5 路线，上述审查缺陷与实机故障注入未收口前不进入 P4 |
