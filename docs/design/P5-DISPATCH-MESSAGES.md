# P5 原生 Harness 领取消息

> FROZEN · 2026-12-16 已停止开发。下文为历史约定，不再派发或续跑。见[封版状态](../../PROJECT_STATUS.md)。

状态：READY_TO_SEND。当前 WebCodex Runner 未提供可用原生 MCP/Plugin 派发入口；本文件是待从原生客户端发送的消息模板，不是已送达回执。

## 发给 Antigravity（AG-LEAD）

请在当前 Multi-Harness Workbench 项目中读取并领取完整长任务：
- docs/design/P5-WORK-AG-LEAD.md
- docs/design/P5-A11-A14-execution.md
- docs/design/P5-A13-run-inspector-project-brief.md
- docs/research/P4-final-controller-signoff.md

你是当前主力。先与 Codex 原生通信协商 P4 基线复审、文件所有权和接口。Codex 复审期间，你可以并行做 A11/A12 复用盘点及 A13 schema/隐私可行性只读调查；P5-0 冻结前不得改 P5 运行时代码。主动使用原生 mh_team 发送消息、读取回复、协商和记录证据。允许自主拆解与动态规划，但不得改变总目标、权限、预算或验收。每个真实原生运行须先提交新计划和预算等待批准。

## 发给 Codex（CODEX-SUPPORT）

请在当前 Multi-Harness Workbench 项目中读取并领取完整长任务：
- docs/design/P5-WORK-CODEX-SUPPORT.md
- docs/design/P5-A11-A14-execution.md
- docs/research/P4-final-controller-signoff.md
- docs/research/P5-evidence-ledger.md

你是当前副手和独立审查者。第一任务是对 P4 已验收的八个未提交文件做只读完整 diff 复审，核对 SHA、11 个原始运行审计、263/263 回归和 native_audit。不要修改被审查文件。请通过原生 mh_team 向 AG 发送领取确认、审查计划和问题，并读取其回复。随后负责 A11/A12 反例测试与独立复审、A13 隐私/接口审查、A14 clean-room 复现。预算不足时报告，不得跳过独立审查。

## 双方共同要求

- 任务书是唯一执行基线；V1 工程契约 1.1 和 ADR-009 是上位约束。
- 原生消息必须在客户端通过真实工具调用产生；文件写入不等于原生消息送达。
- 同一文件单写者，接口先协商，产物交接绑定 SHA。
- 不盲目重放 unknown，不继承旧 P4 运行授权。
- 普通局部决策自主推进；重大目标/护栏/权限/预算/验收变化才暂停请示。
