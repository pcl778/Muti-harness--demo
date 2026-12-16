# P3 Runtime Integration：复用评估输入（2026-12-14）
用户要求：沿原 V1 工程契约 P2→P3→P4→P5，不因外部方案改变路线。资料为候选库，不等于已验证依赖。当前 a9b1e96，88 项回归基线；双端原生 MCP 发信已验，自动接收/常驻调度尚未验。
## 已核对的公开文档（2026-12-14；非完整源码审查）
- Symphony https://github.com/openai/symphony/blob/main/SPEC.md blob cd24131a1e2358cbfecc4f6efb028fc9fc6edefc：单一权威 orchestrator、任务 eligibility/concurrency、polling/reconciliation、退避。规范为 draft；不能直接重试未知副作用；保留本地持久账本。核对 §§4,5,8 的适用点。
- Scion https://github.com/GoogleCloudPlatform/scion/blob/main/docs-site/src/content/docs/concepts.md blob a0f9e461cae0865dbbf73241d6a8833833c36920：Phase/Activity/Detail 分离，blocked 等特定事件，idle 等新任务，task_completed 是任务状态而非轮次结束；自动唤醒为策略。保留原生桌面会话，不引入容器 Hub。
- Open Agent Bridge https://github.com/kevinArgueta96/open-agent-bridge/blob/production/README.md blob 5b747393fcb60b4e79328c529adca999a1bdbf6b：identity namespace、conversationId、reply、SQLite ACK、bounded inbox、idle 后 App Server turn/start。Antigravity 是 agy CLI，不能代替已经验证的 App Sidecar；不提取凭据，不改原生存储。
- AWS CAO https://github.com/awslabs/cli-agent-orchestrator 与架构 https://awslabs.github.io/cli-agent-orchestrator/docs/core-concepts/architecture/ ：用户资料指出 Event Bus/InboxService/异步委派，当前架构页读取失败，README 已核对但尚未确认具体源码及许可。可继续源码核查，不能声称已复用。
- 其他用户候选：Omnigent (omnigent-ai/omnigent), Overstory (jayminwest/overstory), AionUi (iOfficeAI/AionUi), AgentsMesh, Raven, Agent Cast, Zeroshot。分别用于后续控制面/文件协作/任务管理/验收，当前不扩大 P3。
## 复用判断
直接使用 SQLite/官方 MCP SDK/现有原生 Adapter、Guard、Coordination；借鉴事件唤醒+周期性核对、状态分离、消息关联。优先标准库及 OS 锁，避免第二套账本、全局插件/审批变化、引入整框架。外部代码复用须核实许可/版本/可替代性，不执行第三方安装器。保留 A01–A06 及未知结果冻结，未验不标 PASS。
