# P3-01 独立原型：持久消息存储

日期：2026-12-13。状态：独立原型、局部回归通过；P2 尚未收口，未正式集成原生 Adapter。分支 p3/message-store-prototype 从 P2 已有测试快照分出，后续基于通过门禁的 P2 整合。

## 目标与范围

提供供本地确定性控制面使用的 SQLite 持久消息存储。复用 SQLite 的 WAL、事务、唯一约束及外键，而不是自研存储引擎。未来使用标准 MCP SDK 暴露狭窄 worker 工具，评估 A2A 协议的 message/task 语义；本轮不声称实现 MCP Server 或 A2A。参考：
- https://sqlite.org/wal.html
- https://sqlite.org/lang_transaction.html
- https://github.com/modelcontextprotocol/python-sdk
- https://a2a-protocol.org/

## 详细设计

- Principal(project,worker) 必须由可信控制面依据原生会话/授权身份构造。原型 Python 类型不是认证凭证，不能直接暴露给不可信调用者；后续 MCP 请求不得自行填写发送人或行政身份。
- 消息 ID 在项目内唯一，完整不可变 envelope 的 SHA-256 用于同 ID 冲突检测；项目间允许独立使用同一 ID；所有状态转换和审计按 project/message_id 共同限定。
- 状态：pending → claimed → acknowledged；过期或不确定副作用 → unknown。acknowledged 表示投递证据已确认，不等于接收者任务完成。
- BEGIN IMMEDIATE 串行化写事务，原子领取；每个受控投递具有 claim_id 和期限；一连接对应一线程，多个连接通过 SQLite 锁协调。
- 采用每接收者严格 FIFO。unknown 阻塞该接收者后续派发，不阻塞其他接收者或项目；不允许为吞吐量而跳过不明副作用。过期认领转 unknown，不自动重新入队。
- 可信 recovery 入口可重启后找回 unknown 与旧 claim_id；仅在权威非投递证据及原执行者已经隔离时才允许显式恢复 pending。数据库 fence 不等同原生端执行隔离，原生调用仍须用稳定的业务 request ID、适配器核对和租约管理。没有跨系统原子性/端到端 exactly-once 声明。
- 初始化版本化；旧未版本化原型 DB 拒绝打开，不隐式迁移或删除数据。正式迁移、锁竞争退避、时间漂移监控、配额、保留期限、隐私和权限配置待设计。

## 自举协作证据

网页总控通过 native Codex project/thread/goal 启动独立编码任务；原生 Goal 16,000 Token 在报告 25,160 Token 时返回 budgetLimited，未产生代码，已核对中止，未提高同一任务预算重试。总控实现确定性原型，Mac 初次 51/51 回归。将实际事务与状态机代码节选交给 Antigravity 原生独立 Reviewer（未提供全部 schema/辅助函数），其审查发现全局 ID 冲突、重启后认领凭证恢复及原生端 fence 不完整等风险。采纳可在原型层解决的建议，修复项目内 ID 隔离、过期转 unknown、可信恢复列表、显式先前执行者 fencing 条件，并保留外部副作用限制。未采纳将 unknown 自动重发或放宽 FIFO 的做法。

代码快照 5e22c5d8e7d602bf07a5b3aecb2090fab6e6c37b：Mac 54/54 回归通过（既有 43 项 P2 + 11 项消息存储测试），1.825 秒。命令 python3 -m unittest discover -s tests -v。包括多连接竞争、项目隔离、迟到 ack/fence、重启恢复、FIFO、未知结果、审计、旧 schema 拒绝。审查是旧版代码的定向独立反馈，不表示修复后已通过最终独立复审。

## 后续门禁

P3-02：可信消息入口与稳定 request_id 关联，真实 MCP 工具身份来源、消息权限、循环/预算、项目隔离、持久事件游标。
P3-03：共享记忆、文件所有权/工作树、结构化状态；故障注入与恢复。
P3-04：仅在 P2 原生终止/接管门禁满足后，将真实 Adapter 接入独立 P3 调度实验；真实双 Harness 自主消息收发与恢复，最终 A04–A06。
当前无自动跨 Harness 投递、无外部监听、无真正跨系统幂等或硬性模型预算，禁止提前宣称 P3 完成。


## Worker 工具入口（062b12b）

新增协议无关的 WorkerMailbox：可信宿主固定 principal 与可联系的成员，提供 list_workers/send_message/get_message；模型不能在工具参数中声明发送方或项目。未确认的入站消息不返回给收件人；工具回执不暴露 claim_id、内部 seq 等管理数据；admin/recovery 不进入 worker 工具列表。真实认证、额度与 OS 隔离仍由可信运行时实现。

固定代码快照 062b12bb7b72bcb7c7de4102ff2f48ff030974f6：Mac 55/55 PASS（43 项 P2 基线、11 项持久消息测试、1 项 worker 边界测试），1.791 秒。未接入真实 MCP。Mac Runner 当前可用 python3=3.9.6，未安装 mcp，PATH 与 Homebrew 常见目录中未找到 uv/Python 3.11–3.13。官方 MCP Python SDK 需要 Python>=3.10（https://pypi.org/project/mcp/），v2 当前稳定但须验证各 Harness 协议兼容。暂不自造 MCP 协议、不改系统 Python；下一步在专用隔离运行环境使用官方 SDK，选择并锁定验证版本。上述环境检查不证明机器上绝无其他 Python 安装。
