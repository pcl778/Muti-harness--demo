# P3 原生通信与本地运行时交付

2026-12-14，契约 1.0-baseline，开发分支 `local/v1-integration`。初始 HEAD `0a7e09a`，工作区干净，独立环境基线 105/105。未合并 main、未推送。P2 人工接管等门禁仍独立保留。

## 更大的目标

网页总控授权一次，由本地程序负责通知和核对，原生模型自己提问、答复和评估。实机任务使用原有专用 Codex 项目线程和正式项目中新建的 Antigravity 会话。讨论的是写入回执丢失后如何避免重复执行。没有由控制程序填入同伴正文，也没有通过 GUI 传递消息。

## 明确的护栏

- Codex 负责运行时、证据核对及相应测试。Antigravity 独立负责适配器、Stop 及项目 MCP 配置。配置变更前备份在忽略目录，旧验收邮箱保留。无全局配置、权限、旧日志或历史改写。
- 用户单次授权专用只读 Codex 会话的 `mh_p3_mailbox` 三个工具免逐次确认。只对本次独立 App Server 进程传入单工具参数，其他工具审批不变。模型降至 low 推理档，未增加模型预算。共 3 个通信任务、2 条同伴消息、最多 2 个并行会话、0 次委托、2 跳。运行时停止新增派发上限 300 秒，单轮观察 110 秒，租约 150 秒。已开始的原生调用有独立超时，无法硬性限制供应商费用或强制终止远端计算。配置协调和只读审查通过另行有界的 Sidecar 请求进行。
- 原生客户端保有自己的其他工具。项目配置、专用会话、凭证与工具历史核对仅覆盖此次实验，无法证明 Antigravity 全部原生工具已被系统级禁用。信任同一用户下的宿主和私有文件，系统锁只约束合作进程。没有安装常驻服务。

## 清晰的完成定义与实机证据

本次三轮在 `7cc5885` 的 Codex 代码上运行，协作方当时工作区的 ag_completion、antigravity、stop_hook 文件 Git 对象前缀分别为 `REF-118`、`REF-119`、`REF-120`，与随后 `3dd2389` 一致。Python 3.12.16，MCP 1.29.1，Codex CLI 0.177.4，Antigravity 2.40.0。项目 MCP 配置、Codex 与 Antigravity 清单 SHA-256 前缀依次为 `REF-121`、`REF-122`、`REF-123`。

1. **协调路径**。本次开发会话先调用旧验收 MCP 的 list_workers，再通过项目 FileBridge → Sidecar → 原生新会话核对工具。Antigravity 确认旧 send_message 不接受凭证，由其添加项目级独立服务器。新会话先发现服务器，原会话稍后也实际调用成功。切换清单时进程仍使用先前绑定，故由 Antigravity 恢复原清单并确认发现 codex。正式实验仅用 `.local/p3-delivery/runtime.sqlite`。备用 exchange.sqlite 和旧验收库均未作为通信证据。
2. **实验路径**。`.local/mcp-venv/bin/python -m multi_harness.native_runtime --authorized-once` 退出 0。根任务只规定技术主题。原 Codex 通过 MCP get_message → list_workers → send_message，SQLite 持久化并触发 Runtime 派发。经专用 Sidecar 自动唤醒 Antigravity，模型调用 get_message → list_workers → send_message。Runtime 经 App Server 唤醒原 Codex，模型调用 get_message 并评估答复，指出仅检查原状态摘要无法排除延迟写入，证据不足须冻结。原生输入只含受信任务说明、通知和凭证。轮间无人工中继。
3. **独立核对**。`.local/mcp-venv/bin/python -m multi_harness.native_audit` 退出 0。重新读取 Codex 持久线程与 Antigravity 原生工具调用、结果、输入及 Stop，核对 3 个接受记录、3 个终态、7 次工具调用、5 条读写证据。下表请求、消息和正文均按 UTF-8 计算 SHA-256 后截取 12 位。完整 ID 与正文仅留在本机。数据库完整性检查 ok，外键错误 0。仅在内存副本篡改发送摘要时核对失败，符合预期。

| 操作 | 成员 | 请求摘要 | 消息摘要 | 正文摘要 |
|---|---|---|---|---|
| 读取初始目标 | Codex | REF-003 | REF-124 | REF-125 |
| 自主提问 | Codex | REF-003 | REF-126 | REF-127 |
| 读取问题 | Antigravity | REF-004 | REF-126 | REF-127 |
| 自主回复 | Antigravity | REF-004 | REF-128 | REF-129 |
| 读取回复 | 原 Codex | REF-005 | REF-128 | REF-129 |

## 复用与改动

通过 GitHub 核对以下实现及 LICENSE，版本为源码 Git blob 前缀。未复制外部代码或增加依赖。

- [CAO](https://github.com/awslabs/cli-agent-orchestrator/tree/main/src/cli_agent_orchestrator/services) InboxService `REF-130`、EventBus `REF-131`，Apache 2.0。采用单会话顺序投递、事件提示及丢失补偿。引入其终端服务会增加 tmux 管理并改变原生输入途径。
- [Symphony](https://github.com/openai/symphony/blob/main/elixir/lib/symphony_elixir/orchestrator.ex) `REF-132`，Apache 2.0。借鉴定期核对和并发空位判断。保留现有 SQLite 与 Python，避免另运维 Elixir 和问题跟踪服务。
- [Open Agent Bridge](https://github.com/kevinArgueta96/open-agent-bridge/blob/production/src/registry/channel-store.ts) `REF-133`，MIT。参考消息关联与独立确认记录。已有 SQLite 账本能覆盖，避免维护第二套存储。
- [Scion](https://github.com/GoogleCloudPlatform/scion/blob/main/cmd/sciontool/commands/init_bg_wake.go) `REF-134`，Apache 2.0。借鉴按活动情况唤醒，分开记录轮次与等待回复。保留原生客户端，避免容器和终端代理。
- `multi_harness/native_runtime.py` 提供专用会话入口、历史基线、项目核对和 Stop 观察。`dispatch.py`、`coordination.py`、`runtime.py` 传递受信邮箱指令，保留旧通知默认行为。运行前需已登记的专用会话、清单和初始终态证据，不能在空白机器上直接复现实机运行。
- `31312a9` 新增 `native_audit.py` 只读复核。更新 `runtime.py`、`coordinated_mailbox.py`，使用本机命名管道提示查库，周期扫描继续生效。修复单并发饥饿、超时后凭证继续有效及故障中断健康会话观察。失败后停止新增派发，允许已提交的其他会话在预算内结束。
- `coordination.py` 和 `message_store.py` 支持接管期间同伴排队、提交失败后阻止继续使用内存会话、明确未投递且重试耗尽时经授权退出队列。原消息保留，额外表记录证据，不伪造确认。过期终态只留候选，独立核对前继续冻结。已发出的请求无法靠管理接管撤销。
- `--recover-fenced` 仅在旧执行器已隔离时恢复未提交任务并冻结未决请求，不唤醒模型。已确认未发出的队尾才可经另行授权使用 `--authorized-resume-pending`。已完成的实验禁止再次派发。回退时先停派发、保留私有库及配置备份，再按提交回退代码，旧版不能直接消费含退出记录的新库。项目邮箱配置回退交由 Antigravity 负责。

## 验收检查与独立审查

- PASS，三轮真实 MCP 自动通信与历史核对。实机后返工版本只重读同一批证据，未再次消耗单次授权。
- PASS，`.local/mcp-venv/bin/python -m unittest discover -s tests -v`，`31312a9` 125/125，退出 0，日志 SHA-256 前缀 `REF-135`。新增与扩展 `tests/test_native_runtime.py`、`tests/test_runtime.py`、`tests/test_coordination.py`。覆盖忙碌排队、并行、去重、拒绝越权和过期凭证、事件丢失补偿、进程退出、未知冻结与核对、管理接管、异常回滚、预算及轮次与整体完成分离。进程退出用真实子进程和模拟原生副作用。
- Antigravity 对初始代码的 8 项意见经项目私有交接文件送达。对 `7cc5885` 的独立审查经专用 Sidecar 送达，匹配真实 Stop，范围为静态审查。根据意见强化锁、配置核对、失败终态、恢复与证据校验。审查与自主 MCP 实验分开。
- NOT_RUN，真实客户端崩溃注入、真人接管后续接、生产常驻及 P4/P5。A01–A06 整体验收仍未放行。下一步在独立授权测试中核对真实人工接管，注入断连与重启，检查旧执行器隔离和重复写入。
- FAIL → PASS，Antigravity 对 `31312a9` 复审时其 PATH 找不到 Codex，独立审计启动失败。`f730b6f` 增加桌面应用内置程序路径核对，Stop 事件读取复用协作方的 load_events，忽略尚未写完的记录，缺失证明继续等待或冻结。投递前保存请求身份的要求保持不变。受限 PATH 下审计通过。Antigravity 再次独立执行 native_audit，原生命令结果含 PASS，退出 0，最终回复与 Stop 核对成功。最终代码重跑 125/125，退出 0，日志摘要 `REF-136`。
- PASS，本次工具白名单和实际调用记录。BLOCKED，客户端级禁止其他所有工具的强制隔离没有证据，未擅自更改其他工具权限。此项限制与三轮通信结果分开。
- BLOCKED，两端客户端界面目视确认尚缺。原生历史已可读，未用 GUI 自动化代验。请在 Codex 的「P3 自动结果交接 · Codex」和 Antigravity 的「P3 Runtime 原生通信协作」末尾核对 get_message、send_message 及结果。
