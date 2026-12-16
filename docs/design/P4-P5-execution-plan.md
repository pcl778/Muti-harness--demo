# P4–P5 连续工程执行计划

> FROZEN · 2026-12-16 已停止开发。下文为历史约定，不再派发或续跑。见[封版状态](../../PROJECT_STATUS.md)。

- 日期：2026-12-16
- 权威依据：PRODUCT_VISION.md、V1_ENGINEERING_CONTRACT.md（1.1）、ADR-001–009
- 当前状态：P4 A07–A10 总控 PASS；P5 已批准启动，当前 P5-0 READY_TO_CLAIM；A11–A14 NOT_RUN。
- P4 签署：docs/research/P4-final-controller-signoff.md
- P5 主任务书：docs/design/P5-A11-A14-execution.md
- 任务卡：docs/design/P5-WORK-AG-LEAD.md、docs/design/P5-WORK-CODEX-SUPPORT.md
- A13 候选项目：docs/design/P5-A13-run-inspector-project-brief.md
- 证据账本：docs/research/P5-evidence-ledger.md

## 1. 最新基线

- P4 A07–A10 已全部 PASS；11 个有效原始实机运行逐一 audit PASS、native_rpc_verified=true，SQLite integrity/FK 检查通过。
- 当前回归 263/263 unittest PASS（43.884s），multi_harness.native_audit PASS，git diff --check PASS。
- 分支 local/v1-integration；HEAD 099efc43431797682647ef8e98bbe22dd3c49e41；八个 P4 已验收文件仍未提交；P4 loader REF-002。逐文件 SHA 见 P4 签署。
- 先由 Codex 只读审查八个 P4 文件，再由作者修复（如需）并复审，随后只提交 P4 冻结基线。不推送、不合并。
- WebCodex 当前 Runner Plugins=0、MCP Servers=0；本轮尚未从网页总控向原生 Codex/Antigravity 发送任务或获得 ACCEPTED 回执。成员任务卡已落盘，状态为 READY_TO_CLAIM；不得把文件写入说成原生消息送达。

## 2. P5 实施顺序

| 阶段 | 内容 | 依赖 | 通过出口 |
|---|---|---|---|
| P5-0 | P4 基线差异独立复审与冻结 | P4 总控 PASS | 稳定本地提交、工作区干净 |
| P5-1 / A11 | 确定性质量门禁 | P5-0 | 正负例全通过、独立复审 PASS |
| P5-2 / A12 | 有限返工、预算和回归 | A11 | 预算/停止/回归反例全通过 |
| P5-3 / A13 | 真实双 Harness 小型项目 | A11、A12 | 真实项目端到端和原生协作证据齐备 |
| P5-4 / A14 | 干净环境安装、运行、恢复、卸载、回滚 | 可提前准备；最终绑定完整候选版 | clean-room 复现 PASS |
| P5-5 | V1 最终合账 | A11–A14 PASS | A01–A14 全 PASS，P1–P5 DoD 齐备 |

A11→A12→A13 为硬依赖。A14 可提前准备，但最终验收必须针对完整候选版本。不得用 P4 成功运行代替 A13。

## 3. 初始岗位与动态调整

- AG-LEAD：主力实现、集成、A13 项目组织和 A14 交付。
- CODEX-SUPPORT：P4 只读独立复审、A11/A12 反例测试与复审、A13 数据/隐私审查、A14 clean-room 复现。
- Web 总控：目标/护栏、任务书、证据账本、重大决策和最终签署。
- 用户：批准重大目标/护栏/预算变化、真实原生窗口和发布动作。

AG 主力、Codex 副手是当前额度偏好，不是永久角色绑定。根据能力、权限、会话占用和用户报告额度动态调整；未知额度标 unknown。作者不得独立审查自己的同一产物。

## 4. 原生通信、文件协作和写入规则

AG 与 Codex 应主动使用获准原生 mh_team/MCP 发现同伴、发送消息、读取回复、协商接口。消息用于协商，文件用于持久交付；A13 必须保留真实 Harness、原生会话、工具调用、消息摘要和回执。文件共享、Web 总控转发或模拟消息不能替代原生双向通信。

同一文件单写者；跨模块并行先冻结文件所有权，接口先协商再实现；需要并行改同一工作区时使用隔离工作树。Reviewer 默认只读。

## 5. 预算与审批

每个真实原生窗口先生成独立 request，包含目标、成员/会话、允许工具、模型/推理档位（若可见）、轮次、消息、委托、并发、时间、可观测成本、超限行为和源码/config/loader 摘要。启动前由操作者批准；旧 P4 request 不继承、不重放。预算必须覆盖执行、审查、集成测试和恢复。权限未知、unknown 副作用、预算耗尽、活动窗口冲突或配置漂移时停止新增派发。

## 6. P5 / V1 发布门禁

A11–A14 全部 PASS；A01–A10 证据与最终候选版本兼容且受影响部分已回归；A01–A14 全部必需门禁 PASS；P1–P5 DoD 齐备；至少一个真实双 Harness 项目端到端；clean-room 安装/运行/诊断/恢复/卸载/回滚可复现；证据绑定完整、隐私扫描通过、最终独立审查和全量回归 PASS，才可由总控宣布 V1 正式完成。

V2 Intelligent Supervisor 仅在 V1 正式完成后另行立项。

## 7. 历史记录

P4 W1/W2、W2C 的详细历史运行、旧 BLOCKED 状态和原始 request 证据保留在 docs/research/P4-controller-evidence-ledger.md、P4-native-team-codex-review.md 和原始运行目录。本文只维护当前执行路线；历史状态不回写。
