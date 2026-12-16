# V1 实施路线与阶段门禁

> FROZEN · 2026-12-16 已停止开发。下文为历史约定，不再派发或续跑。见[封版状态](../PROJECT_STATUS.md)。

本文件定义长期实施路线、阶段依赖与执行纪律，不重复记录随时会变的测试通过数字。当前阶段状态与版本绑定以 [P5 证据账本](research/P5-evidence-ledger.md) 为准，当前动作见 [执行队列](EXECUTION_QUEUE.md)。

以 [V1 总体工程契约](V1_ENGINEERING_CONTRACT.md) 和 ADR-001–009（权限边界见 [ADR-009](decisions/ADR-009-managed-permission-boundary.md)）为准。优先纵向打通一条最小闭环，再扩展，不同时铺开所有复杂功能。

产品层级定义见 [Multi-Harness Workbench 产品愿景](PRODUCT_VISION.md)。产品愿景定义产品身份，不替代本文件所引用的 V1 工程契约和 ADR。协作约定见 [AGENTS.md](../AGENTS.md)。

| 阶段 | 先调研 | 最小实验 | 正式开发出口 |
| --- | --- | --- | --- |
| P1 基础骨架 | 已有控制平面、插件接口、项目策略设计 | 用模拟 Worker 演练任务/角色/权限关系及配置加载 | 最小可运行骨架、公共契约、项目注册与测试入口；选型有证据 |
| P2 原生 Adapter | Codex App Server/已有原生队列；Antigravity Sidecar/agentapi/Transcript/Hooks；ACP/MCP 适用边界 | 独立测试会话，两轮发送与真实回复读取，重连/重复/未支持场景；验证人工接管 | 两种 Adapter、共同契约测试、能力声明；A01–A03 |
| P3 通信与状态 | SQLite 与持久队列、Letta、LangGraph/Temporal 等模式 | 持久化消息交换、断点恢复、去重及未知副作用；项目记忆交接 | 消息总线、State Store、文件记忆；A04–A06 |
| P4 自主协作 | 轻量调度器、Temporal/Agent Framework 的依赖及重试模式 | 本地运行两个角色、受控子任务、局部替代、人工接管、预算阻塞 | 动态任务图、任命、权限/资源、离线执行；A07–A10 |
| P5 验收交付 | pytest 或同类工具、CI、独立审查、可观测性实践 | 注入缺陷、验证硬门禁否决与返工；真实端到端项目 | 可复现测试与部署、版本证据、独立审查；A11–A14 |

## 顺序

1. 先验证 P2 的真实原生会话接口风险（最小实验可先于完整 P1 实现）；不通过则修正技术路线，不以 CLI 独立会话或 GUI 假装实现需求。
2. 根据 P2 发现冻结公共契约与能力模型，构建 P1/P2 最小骨架。
3. 按 P3、P4、P5 逐步集成。验收测试从第一阶段开始，而非等 P5 才编写。
4. 完整 V1 通过后再用 V1 组织 Harness 协作建设 V2。

## 任务卡格式

- 任务 ID、阶段、父任务/依赖、对应契约及验收 ID
- 目标 / 护栏 / 完成定义 / 可执行验收
- 复用候选（公开来源、版本/许可证、适配限制）、实验及选型理由
- 写入范围、执行者、独立审查者、预算和停止条件
- 状态：待调研、实验中、待决策、实现中、待验收、通过、阻塞
- 证据：源码版本、命令、输出摘要、缺陷、回归结果、回滚步骤

## 阶段依赖与最终门禁

- **P5 内部依赖**：A11 → A12 → A13；A14 可提前准备，但最终验收必须针对完整候选版执行（详见 [P5 总任务书](design/P5-A11-A14-execution.md)、[AG 任务卡](design/P5-WORK-AG-LEAD.md)、[Codex 任务卡](design/P5-WORK-CODEX-SUPPORT.md)）。
- **V1 最终门禁**：A01–A14 全部 PASS、P1–P5 DoD 齐备、至少一个真实双 Harness 项目端到端、clean-room 安装/恢复/卸载可复现、独立审查与证据绑定完整。
- **V2 前置**：只有 V1 正式签署通过后，才进入本地智能 Supervisor 设计与最小实验。

## 任务执行纪律

每个阶段遵循调研 → 详细设计与预先冻结测试 → 隔离实验 → 实现 → 单元/集成/独立审查 → 证据归档与回归。任务必须包含目标、护栏、完成定义、验收、写入范围、执行者、独立审查者、预算和停止条件。

---

> **历史检查点归档：** 以下保留 2026-12-16 P5 启动前的旧执行状态检查点原文，仅供追溯历史基线与引用目标，不再代表当前状态或测试数字；实时状态请见 [P5 证据账本](research/P5-evidence-ledger.md) 与 [执行队列](EXECUTION_QUEUE.md)。

## 当前执行状态（2026-12-16）

- **P1–P3：** A01–A06 已收口，保留 C07 总控签署和原生通信/接管/权限/恢复证据。
- **P4：** A07–A10 已由总控最终签署 PASS。见 docs/research/P4-final-controller-signoff.md。11 个有效原始运行重新审计通过；当前工作区 263/263 unittest PASS；multi_harness.native_audit PASS。
- **P4 基线：** HEAD 099efc43431797682647ef8e98bbe22dd3c49e41；8 个已验收文件仍未提交；loader digest REF-002。先由 Codex 独立复审并冻结本地提交。
- **P5：** 已批准任务书和分工。当前 P5-0；A11–A14 均 NOT_RUN。详见 docs/design/P5-A11-A14-execution.md、P5-WORK-AG-LEAD.md、P5-WORK-CODEX-SUPPORT.md。
- **A13 默认候选：** Workbench Run Inspector，只读运行账本审计 CLI；须先做 schema/隐私可行性核查后冻结范围。
- **V1 最终门禁：** A01–A14 全部 PASS、P1–P5 DoD 齐备、至少一个真实双 Harness 项目端到端、clean-room 安装/恢复/卸载可复现、独立审查与证据绑定完整。
- **V2：** 尚未启动；只有 V1 正式签署后才进入 Supervisor 设计和最小实验。
