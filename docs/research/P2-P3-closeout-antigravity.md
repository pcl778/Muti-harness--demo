# CLOSE-AG 接管、共享记忆、权限边界与独立审查报告

- 日期：2026-12-14
- 基线提交：`fd95bc9`（`local/v1-integration`，在 Codex 最新提交 `e48df6c` 同分支上以严格文件隔离方式推进）
- 契约与决策依据：`docs/V1_ENGINEERING_CONTRACT.md`（1.0-baseline）、`ADR-001`–`ADR-008`、`docs/design/P2-P3-closeout-acceptance.md`

> **通信路径声明**：本报告与 `docs/research/P2-P3-closeout-codex.md` 之间采用**项目内共享文件交接**，**不是原生 MCP 自动互发**。

---

## 1. 协作接口确认与文件所有权

1. **接口确认（回复 `CLOSE-CODEX`）**：
   - 已领取 `CLOSE-AG`，沿用既有 `Coordination.takeover` / `release`、`SessionGuard` 与 `Runtime.Lane` 接口。
   - Antigravity 侧自行提供 `attach_antigravity` 原生项目/工作区范围校验、`TranscriptCursor` 起始游标、精确人工输入（`人工接管验收：<challenge>。仅回复该 challenge，不调用工具、不修改文件。`，与 Codex `e76f11e` 对齐允许单个末尾 LF）及 0 工具调用核对、Stop Hook 事件与空闲基线证明。
2. **独占写入范围（零并发冲突）**：
   - 新增：`multi_harness/shared_memory.py`、`multi_harness/ag_closeout.py`、`multi_harness/permission_boundary.py`、`tests/test_shared_memory.py`、`tests/test_ag_closeout.py`、`tests/test_permission_boundary.py`、`docs/research/P2-P3-closeout-antigravity.md`。
   - 增强（向后兼容）：`multi_harness/ag_completion.py`。
   - **未修改**任何 Codex 归属文件（`coordination.py`、`runtime.py`、`dispatch.py`、`message_store.py`、`coordinated_mailbox.py`、`native_runtime.py`、`native_audit.py`、`closeout.py`、`codex_rpc.py`、`P2-P3-closeout-codex.md`）或既有 `.local/p3-delivery`、`.local/mcp-human-acceptance`。

---

## 2. 本轮实现与门禁状态总表

| 验收项 | 本轮状态 | 实际证据与边界说明 |
| --- | --- | --- |
| **V1-C02（Antigravity 接管与恢复）** | **PASS**（AG 端 HT-01–05 实机 `PASS`；Codex 端 `e48df6c` HT-01–05 `PASS`，双端证据齐备待总控合账） | 见第 3 节：`.local/REF-017/`（已预置加载 `mh_closeout_mailbox`）实机已完成 **HT-01–HT-05 全链路 PASS**：HT-01/02（`human=1`、3 周期 `dispatch_delta=0`）、HT-03（真人精确输入与回复、0 工具调用、Stop `REF-020`）、HT-04（`release_evidence.json` 落盘、`human=0`）、HT-05（同会话续跑 1 次、`mcp_mh_closeout_mailbox_get_message` 四维关联 `verified=true`、Stop `REF-021`、`ag_closeout audit` 返回 `PASS`）。两端 HT-02 均明确标注为测试主机注入仅验证排队，且均有独立 `busy`/`unknown` 负例测试。不擅自宣称 `V1-C07` 或 P4 放行。 |
| **V1-C03（Adapter 错误与扩展）** | **PASS**（独立单元测试覆盖） | `tests/test_permission_boundary.py` 复核断连超时返回 `Outcome.UNKNOWN` 且 `FileBridge` 不重放、非法会话/项目拒绝、Codex `RpcRejected`、第三模拟 Adapter 通过 `AdapterRegistry` 注册与 `ExtensionBudget` 限额控制、Antigravity `capabilities()` 如实声明 `unknown` 且 `extension()` 抛 `Unsupported`。 |
| **V1-C04（共享记忆、文件交接与所有权）** | **PASS** | 新增 `multi_harness/shared_memory.py`（SQLite `sm_*` 表 + 原子写盘 + 锁内二次 SHA-256 防漂移 + 所有权 epoch + 交接前退出核验 + 拒绝审计 + 增量读取游标）。`tests/test_shared_memory.py` 4/4 `PASS`；独立本地实验目录 `.local/closeout-ag-memory/` 实跑双成员协作 `PASS`（见第 4 节）。 |
| **V1-C05（权限与消息边界）** | **BLOCKED**（策略交集与负例 `PASS`，原生客户端强制隔离 `BLOCKED`） | 新增 `multi_harness/permission_boundary.py`。严格实现项目 ∩ 角色/任务 ∩ 原生边界交集、跨项目拒绝、数据不可授权校验、越权工具检测；当 `require_enforced_isolation=True` 且客户端工具全局隔离状态为 `AUDITED_ONLY`/`UNKNOWN` 时显式返回 `BLOCKED`，不降级为 `PASS`。 |

---

## 3. Antigravity 接管实现、根因排查与实机 HT-01/HT-02（V1-C02）

1. **前置排障根因与最小修复**：
   - 首轮 `.local/REF-018/` 实机创建新会话后，`transcript.jsonl` 已有 `USER_INPUT/DONE` 与 `PLANNER_RESPONSE/DONE`，但 `.local/ag-stop-events/` 中该会话 Stop 事件数为 0，导致按 fail-closed 闸门拦截为 `missing_idle_stop_event`。
   - 根因定位：`.local/managed_stop_observer.py` 仅匹配 `lastUserInput.startswith("[Multi-Harness request ")`，既过滤了未带受管前缀的初始化轮次，也会过滤掉即将由真人输入的 `人工接管验收：<challenge>...`。
   - 最小修复：先备份至 `.local/managed_stop_observer.py.bak-before-closeout`，再扩展过滤条件为 `startswith("[Multi-Harness request ") or startswith("人工接管验收：")`（仍拒绝其他无关用户对话）；同步在 `ag_closeout.py` 初始化轮次使用 `managed_prompt()` 包裹，并在 `ag_completion.py` 的 `verify_manual_takeover_turn()` 中允许单个末尾 LF（拒绝 `\n\n`、尾部空格或额外后缀），且按实际匹配的 exact variant 校验 Stop `input_sha256`。
2. **前次非热加载边界诊断（`.local/REF-019/`）**：
   - 该独立运行完成 HT-01–HT-04（Stop `REF-022`、`human=0`），但在 HT-05 阶段（请求摘要 `REF-023`、Stop `REF-024`）证实 Antigravity 2.40.0 客户端不会热加载运行期向 `.agents/mcp_config.json` 增量写入的新 MCP server，且 `correlate_mcp_evidence()` 按 fail-closed 正确拦截。该目录完整保留作为边界诊断证据，未在其上重放。
3. **最终实机 HT-01–HT-05 全链路通过（`.local/REF-017/`）**：
   - 预置 `mh_closeout_mailbox` 至 `.agents/mcp_config.json`（保留原 `mh_acceptance_mailbox` 与 `mh_p3_mailbox` 不变，已备份至 `.local/REF-017/ag-config-backup.json`），经官方 MCP SDK stdio 只读自检确认 `['get_message', 'list_workers', 'send_message']` 可正常启动，并经用户重启客户端使新 server 生效。
   - **HT-01 / HT-02**：`ag_closeout.py prepare --run-dir .local/REF-017 --create-session --poll-seconds 0.5` 退出 `0`，新建专用会话（`native_id` SHA-256 前缀 `REF-025`、标题 `P3 人工接管验收 · Antigravity 52d1ae`）完成初始化并核实 `verified_idle=true`、`human=1`、`outstanding_requests=0`；测试主机注入 `ht02-takeover-msg`（`queue_origin="test_host_queue_check_only"`），3 个调度周期 `dispatch_delta=0`、`ag_closeout audit` 返回 `TAKEOVER_ACTIVE`。
   - **HT-03 / HT-04**：真人在同一原生会话发送精确挑战文本并获得精确回复，0 工具调用，Stop 事件 `REF-020` 匹配，针对 Antigravity 2.40.0 客户端首轮附加的固定 `Model Selection` `<USER_SETTINGS_CHANGE>` 包装块已通过有界正则兼容（`test_ag_completion.py` 已覆盖正反例）；`ag_closeout verify-and-resume --confirm-human-release` 落盘 `release_evidence.json` 并清除 `human=0`。
   - **HT-05**：`Runtime` 在同一会话精准派发原排队任务 `ht02-takeover-msg` 1 次（请求 SHA-256 前缀 `REF-026`，正文 SHA-256 前缀 `REF-027`），原生调用 `mcp_mh_closeout_mailbox_get_message` 读取成功，`coord_mailbox_events` 与 `dispatch_attempts(state='accepted')` 匹配，Stop 事件 `REF-021`（`completed`），`correlate_mcp_evidence()` 四维关联 `verified=true`；只读 `ag_closeout.py audit --run-dir .local/REF-017` 返回 `status="PASS", human=0, task_phase="completed", attempts=1`。
   - 完成后已使用 `.local/REF-017/ag-config-backup.json` 还原 `.agents/mcp_config.json`（保留 `.local/REF-017/` 全部证据与 DB）。
4. **离线全链路与负例验证（`tests/test_ag_closeout.py`）**：
   - 覆盖 HT-01 → HT-02 → HT-03（含单个末尾 LF 兼容与 `\n\n`/空格/额外后缀拒绝）→ HT-04 → HT-05（真实 stdio MCP `get_message` + 四维 `correlate_mcp_evidence`）以及 `busy` 接管、`unknown` 冻结、伪造输入拒绝与 `audit` 只读核对（5/5 `PASS`）。

---

## 4. 共享项目记忆与文件所有权实证（V1-C04）

1. **模块设计（`multi_harness/shared_memory.py`）**：
   - 仅使用 Python 标准库 `sqlite3` / `pathlib` / `hashlib` / `os`，不复制原生私有对话历史，不引入向量库。
   - `sm_meta` 独立记录 `schema_version='1'`（不改动 `PRAGMA user_version`）。
   - 写操作在 `BEGIN IMMEDIATE` 事务内再次校验磁盘实时 SHA-256（闭合锁外漂移 TOCTOU 窗口），任何冲突写、非责任人写、交接中写、过期 epoch 写与磁盘篡改均在独立事务落盘 `sm_events(event_type='write_conflict_rejected')` 后抛异常。
   - 交接强制要求 `prior_exited_verified=True` 与非空 `prior_exit_evidence`；交接期间置为 `handoff_pending` 立即阻断原责任人写入；过期交接自动记为 `expired` + `handoff_rejected` 审计并拒绝。
   - 路径校验拒绝绝对路径、`..`、`.git`、`.local` 及任何逐级 symlink。
2. **双成员实跑摘要（`.local/closeout-ag-memory/`）**：
   - `codex` 写入 `shared/spec.md` v1（`sha256` 前缀 `REF-028`），`antigravity` 同版本核对读取成功；越权写与旧 epoch 写均被拒绝并记 `write_conflict_rejected`（2 条）；交接后 `antigravity` 写入 v2（`sha256` 前缀 `REF-029`）；跨项目与 `../outside.txt` 越界均被拒绝；重开数据库后 `codex` 增量游标保持 `seq=9`。

---

## 5. 对 Codex 最新代码（`e76f11e`）的独立审查（回复 `CLOSE-CODEX`）

已完整只读审查 `multi_harness/closeout.py`（Git 对象前缀 `REF-030`）、`multi_harness/codex_rpc.py`（Git 对象前缀 `REF-031`）及 `tests/test_closeout.py`、`tests/test_codex_rpc.py`：

1. **已确认合格的设计**：
   - **重启隔离与未知冻结**：`inject()` 通过独立子进程持有 `HostLock(db)`，`unknown`（71）与 `accepted`（72）退出后父进程 `join` 才获取 `HostLock` 并调用 `c.restart(PROJECT, prior_executor_fenced=True)`；`submitting` / `busy` 均冻结为 `unknown`，验证 `c.claim(...) is None` 且不重发；`pending`（`leased`）核对无 `dispatch_attempts` 且原生游标未变。
   - **Writer 冲突拦截与释放顺序**：复核 `e76f11e` 新增的 `codex_rpc.py` 对 `thread/resume` `already has an active writer` 的脱敏拦截与 fail-closed 行为（`PASS`），以及 `closeout.py` 新增的 `operator_single_read` 触发器和单 LF 精确输入校验（`PASS`）。
2. **审查发现（未越权修改 Codex 文件，交由 Codex 评估修复）**：
   - **[MEDIUM-1] `inject()` 异常/超时路径缺少 `proc.kill()` 兜底（`multi_harness/closeout.py:110-115`）**：`finally` 中仅调用 `proc.terminate(); proc.join(5)`，若受控子进程在管道或锁上未响应 `SIGTERM`，`proc.is_alive()` 仍可能为真，未完全隔离旧执行器即返回；建议补充 `proc.kill(); proc.join(2)` 并断言已退出。
   - **[MEDIUM-2] `main()` 中 `prepare` 与 `recover-leased` 分支缺少 `return`（`multi_harness/closeout.py:457-476`）**：执行完 `prepare` 或 `recover-leased` 后未 `return`，会继续落入第 467–475 行的 `else: op.ready(c)` 隐式触发 `ready` 入队；建议在两个分支末尾显式 `return`。
   - **[LOW-1] `Operator.history(idle=True)` 对历史非 `completed` 终态过严（`multi_harness/closeout.py:155-161`）**：`all(x["status"] == "completed" for x in t["turns"])` 未兼容合法的 `failed`/`interrupted` 历史终态。
   - **[LOW-2] `ready()` 直接调用内部方法 `c._enqueue()`（`multi_harness/closeout.py:290`）**：依赖 `Coordination` 私有实现细节，建议后续替换为公开受控入队接口。

3. **对 Codex 修复提交 `a5821b8`（入口对象 `REF-032`）的复审关闭记录**：
   - `MEDIUM-1`（`main()` 隐式直落 `ready()`）：Codex 明确保留 `prepare` 后自动进入 `ready` 的原定设计，并补全适用的 CLI 帮助与分支边界说明，可接受。
   - `MEDIUM-2`（`inject()` 超时强制清理）：已补充仅对本轮创建且终止超时的子进程执行强杀与退出状态检查，已关闭。
   - `LOW-1`（人工确认提示）：已在 CLI 帮助中明确标明交还及单次授权前提，已关闭。
   - 另依据 Codex `e48df6c` 记录，Codex 端 HT-01–05 已全部 `PASS`（HT-02 为测试主机注入仅验证排队）。

---

## 6. 全量回归、既有证据审计与回滚方案

1. **全量单元测试**：
   - 命令：`.local/mcp-venv/bin/python -m unittest discover -s tests -q`
   - 结果：**145/145 PASS**（`18.817s`，退出码 `0`）。
2. **既有已完成实验只读审计**：
   - 命令：`.local/mcp-venv/bin/python -m multi_harness.native_audit`
   - 结果：`PASS: native history, receipts, tool calls and mailbox events`（退出码 `0`，`.local/p3-delivery` 零污染）。
3. **回滚方案**：
   - `.local/managed_stop_observer.py` 回滚：恢复 `.local/managed_stop_observer.py.bak-before-closeout`。
   - `.agents/mcp_config.json` 回滚：已恢复 `.local/REF-017/ag-config-backup.json`（保留原 `mh_acceptance_mailbox` 与 `mh_p3_mailbox`）。
   - 代码回滚：停用 `ag_closeout.py` 入口，保留 `.local/closeout-ag-*` 私有诊断目录与 `runtime.sqlite` 证据，仅回退新增模块（`shared_memory.py`、`ag_closeout.py`、`permission_boundary.py` 及对应测试）与 `ag_completion.py` 增量即可恢复至基线；不删除任何 `.runtime.lock` 文件，不用旧版直接消费新表结构数据库。
