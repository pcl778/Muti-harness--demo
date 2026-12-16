# P5 A11–A14 完整工程任务书

> FROZEN · 2026-12-16 已停止开发。下文为历史约定，不再派发或续跑。见[封版状态](../../PROJECT_STATUS.md)。

- 版本：P5-TASKBOOK-1.0；日期：2026-12-16
- 状态：**批准进入 P5-0 基线冻结与实施准备；A11–A14 均 NOT_RUN**
- 权威依据：PRODUCT_VISION.md、V1_ENGINEERING_CONTRACT.md（契约 1.1）、ADR-001–009、IMPLEMENTATION_PLAN.md
- P4 签署：docs/research/P4-final-controller-signoff.md
- 成员任务：P5-WORK-AG-LEAD.md、P5-WORK-CODEX-SUPPORT.md
- A13 项目 brief：P5-A13-run-inspector-project-brief.md
- 证据账本：docs/research/P5-evidence-ledger.md

## 1. 总目标

建设跨 Harness 统一工作台：不替代 Codex、Antigravity 原生 Harness，也不要求所有执行环境预先封装成标准 Agent；由统一控制平面接入原生执行环境，提供任务调度、并行协作、双向通信、会话管理、产物交付与质量验收。

P5 不再增加复杂调度器，而是让 P1–P4 形成可证明、可回归、可部署、可复现的工程交付闭环。操作者提供目标、护栏、完成定义、验收标准和批准资源；Workbench 组织 Harness 自主拆解、协商、执行、通信、交付、测试、独立审查和有限返工；上层连接中断不破坏已授权的本地工作。

## 2. 权威关系与非目标

PRODUCT_VISION 定义产品身份；V1_ENGINEERING_CONTRACT 与 ADR-001–009 定义 V1 护栏和验收；本任务书只细化 A11–A14，不得降低或替换上位契约。

非目标：不建设 V2 Supervisor；不控制第三方 Harness 所有内置工具/模型/Skills/记忆/沙箱（遵守 ADR-009）；不引入无限委托、返工、并发或预算；不以模拟消息/模型自述/单测替代 A13 真实双 Harness 项目；不为命令清单重写 CLI；不修改全局 Hook、认证或其他项目；不推送、不合并 main。

## 3. 不变护栏

1. 保持 Harness-first、统一控制平面、动态岗位/固定职责边界和 V1 扁平组织。
2. 权限、预算、依赖、受管资源写入和验收由确定性逻辑执行；AI 不能覆盖硬失败。
3. 受管身份、项目、消息、任务、文件、版本、委托和预算强制校验；任务所需原生硬限制未知/不支持时 BLOCKED。
4. 不重写 Harness 内部执行环境，不把审计或提示词当权限强制。
5. 同一产物作者不能成为该产物独立 Reviewer；Reviewer 必须绑定不同成员、Harness 和原生会话。
6. 源码、契约、配置、请求、命令、退出码、测试、产物 SHA、审查身份和结果必须关联。
7. timeout/断连/unknown 副作用先核对，禁止盲目重放。
8. 同一工作副本/文件同一时刻单写者；并行用文件所有权或隔离工作树。
9. 每个真实运行前冻结会话、并发、轮次、消息、委托、时间和可观测成本预算；预算不足以覆盖审查/回归时不得派发。
10. AG 主力、Codex 副手为初始分工，可按能力、会话占用和用户报告额度动态换岗；额度不可观测则标 unknown；换岗不重置预算。
11. 普通局部实现无需逐项请示；真实原生窗口、预算/权限扩张、全局配置、重大架构/验收变化和发布动作须审批。
12. 复用 P1–P4 现有模块和成熟组件，避免重复造轮子。

## 4. 阶段依赖

| 阶段 | 内容 | 依赖 | 出口 |
|---|---|---|---|
| P5-0 | P4 基线冻结、差异复审 | P4 总控 PASS | 稳定本地提交 |
| P5-1 | A11 确定性质量门禁 | P5-0 | 正负例全通过、独立复审 PASS |
| P5-2 | A12 有限返工和回归 | A11 | 预算/停止/回归反例全通过 |
| P5-3 | A13 真实双 Harness 项目 | A11、A12 | 真实项目端到端通过 |
| P5-4 | A14 干净环境交付 | 可提前准备，最终绑定候选版 | clean-room 复现/恢复/卸载/回滚 PASS |
| P5-5 | V1 最终合账 | A11–A14 PASS | A01–A14 全 PASS、P1–P5 DoD 齐备 |

A11→A12→A13 为硬依赖。A14 可准备并行，但最终必须针对完整候选版本。P4 运行不得代替 A13。

## 5. P5-0：P4 基线冻结

P4 已总控签署 PASS，但八个 P4 文件未提交。Codex 对八个文件相对 HEAD 的完整 diff 做只读审查；给出反例而非直接修复；作者修复后复审。复核 loader、11 个运行审计、263 项回归和 native_audit。只将签署范围的 P4 文件及报告纳入本地冻结提交；记录 commit/SHA，工作区干净。不推送、不合并、不重放旧请求。

通过条件：提交与签署基线一致，独立复审/审计/回归 PASS，无未解释差异；后续 P5 代码从该提交开始。

## 6. A11：确定性质量门禁

目标：建立通用 Acceptance Gate，决定产物能否 accepted/approved 并允许下游任务消费。先复用 P4 的 artifact/version binding、task acceptance、independent review、audit ledger 和 P3 identity/session，不另造平行系统。

每次 Gate 必须绑定：gate/task/project/submission ID；contract version；source commit 或工作区快照 SHA；config SHA；artifact SHA/version；acceptance criteria 及逐条结果；test plan SHA/test run ID/命令/退出码/测试结果；author member/Harness/native session；reviewer member/Harness/native session；review report SHA/reviewed artifact SHA/reviewed source revision；decision/reason/time/evidence refs。字段可映射现有 schema，但证据语义必须完整。

| ID | 反例/正例 | 预期 |
|---|---|---|
| A11-N01 | 确定性实现错误、测试失败 | 拒绝 |
| A11-N02 | 测试通过但遗漏冻结需求 | 拒绝 |
| A11-N03 | 缺测试报告、命令或退出码 | 拒绝 |
| A11-N04 | 测试对应旧源码 SHA | 拒绝 |
| A11-N05 | 配置摘要与实际运行配置不一致 | 拒绝 |
| A11-N06 | Reviewer 报告对应另一 artifact SHA | 拒绝 |
| A11-N07 | 作者与 Reviewer 是同一成员 | 拒绝 |
| A11-N08 | Reviewer 与作者使用同一原生会话 | 拒绝 |
| A11-N09 | Reviewer 只有文本结论，无身份/会话证据 | 拒绝 |
| A11-N10 | 客观测试失败但 AI Reviewer 给 APPROVE | 拒绝 |
| A11-N11 | 关键验收条目没有逐条证据 | 拒绝 |
| A11-N12 | 缺失/伪造证据或摘要不匹配 | 拒绝 |
| A11-P01 | 版本、配置、测试、独立审查和全部标准匹配 | 通过 |

A11 完成：所有负例由确定性 Gate 拒绝且无受管下游副作用；正例通过；硬测试失败优先于 AI 审查；Reviewer 身份/原生会话/产物 SHA 与作者不同且绑定；缺证据拒绝/BLOCKED；Codex 对 AG 实现只读独立复审。交付设计、实现、正负例、审查报告和证据账本。

## 7. A12：有限返工与回归

目标：在预先批准预算内修复、重测和独立复审；耗尽时确定性停止，不循环、不降低标准。

状态语义：READY→RUNNING→EVALUATING→ACCEPTED；失败且可修复/预算充足→REWORK_PENDING→REWORK_RUNNING→REVALIDATING；不可修复/权限不足/unknown→BLOCKED；预算耗尽→EXHAUSTED；取消→CANCELLED。可映射现有状态名，但 unknown 不得自动重派。

首次执行前冻结 max_rework_attempts、max_dispatch_rounds/turns、deadline/max_elapsed_seconds、max_parallel_sessions、max_peer_messages/max_delegations、可观测 token/cost（不可观测则 unknown）和 Reviewer/测试/回归预留。具体数字按任务复杂度、可用 Harness、人工报告额度和历史耗用确定，不得凭空写死；真实窗口逐一批准。换岗/重启不重置预算；预算不足以完成审查/回归时禁止下一轮派发。

| ID | 场景 | 预期 |
|---|---|---|
| A12-P01 | 首次失败、预算充足、修复后通过 | 有限返工后 PASS |
| A12-P02 | 修改一个模块 | 重跑受影响测试及必要集成/全量回归 |
| A12-N01 | 返工次数耗尽 | 无新派发，EXHAUSTED |
| A12-N02 | 轮次/时间/消息/委托任一耗尽 | 拒绝新增派发 |
| A12-N03 | 连续修复仍失败 | 达上限停止并保留证据 |
| A12-N04 | 用修复前测试验收新源码 | SHA 不匹配，拒绝 |
| A12-N05 | 跳过受影响测试或降低标准 | 拒绝 |
| A12-N06 | 未为 Reviewer/回归留预算却继续 | 拒绝派发 |
| A12-N07 | 重启后重复计数/重复执行 unknown 副作用 | 冻结核对 |
| A12-P03 | 达上限停止且状态/账本/回执一致 | 通过 |

完成条件：预算预冻结、计数单调且跨换岗/重启保持；每次返工记录原因、责任人、文件、旧/新 SHA；受影响测试重跑，必要全量回归绑定新版本；耗尽后无新派发/消息/委托/原生调用；目标和验收不变；独立复审通过。

## 8. A13：真实双 Harness 端到端项目

默认候选 Workbench Run Inspector：只读 CLI，读取脱敏运行账本/任务状态，生成 JSON/Markdown 审计报告。AG 先检查 schema、只读接口和敏感性，Codex 独立复核；不可行则提出同规模替代并交总控确认。详见 P5-A13-run-inspector-project-brief.md。

必须包含：冻结需求/接口/护栏/客观样本；两个不同 Harness 的真实原生会话承担互补岗位；成员自主拆解、协商和动态任命；至少一次真实双向原生通信，保留两端工具调用、读取/回执、会话身份和消息摘要；真实并行或依赖协作；受管文件写入、版本 SHA、交接和下游读取；一次受控失败恢复或局部替代；客观集成测试；作者/Reviewer 分离；最终报告和复现文档。

文件共享不等于原生通信；Web 总控转发不等于成员自主通信。原生接口不可用时可继续非依赖准备，但 A13 原生通信保持 BLOCKED，不得伪造 PASS。

隐私：默认只读脱敏副本/allowlist；不读取或提交 API Key、Cookie、认证材料、私有会话正文、个人绝对路径和原始私密日志。输出只含必要状态、非敏感标识、预算、产物摘要、测试/审查和异常。路径限制项目根；禁止任意 SQL 写入和跨项目查询；提交前 secret/path/content scan。

完成条件：真实 CLI 可用；双原生通信/协作证据齐全；真实失败恢复/替代通过；集成测试和独立审查通过；源码、配置、预算、会话、消息、产物和终态可追溯；无敏感信息泄露。

## 9. A14：干净环境安装、运行、恢复、卸载与回滚

在未参与开发的干净隔离工作树/环境中，仅凭文档和允许的环境配置复现安装、初始化、能力诊断、最小运行、状态检查、恢复、卸载和回滚。优先复用现有 CLI/脚本，先盘点再冻结命令。

| ID | 场景 | 预期 |
|---|---|---|
| A14-P01 | 干净隔离工作树按文档初始化 | 成功，不依赖原开发目录 |
| A14-P02 | 缺依赖/Adapter | 明确诊断，不误报健康 |
| A14-P03 | 注册可用 Harness 并运行最小任务 | 状态/会话/产物可追踪 |
| A14-P04 | 停止/重启后恢复 | 状态/预算一致，不盲目重放 |
| A14-P05 | 卸载项目级组件 | 只清理本项目生成内容 |
| A14-P06 | 回滚配置/安装版本 | 回到记录基线 |
| A14-N01 | 依赖个人绝对路径 | 失败 |
| A14-N02 | 要求复制私密凭据进仓库/配置 | 失败 |
| A14-N03 | 卸载影响全局 Hook/其他项目/原生应用 | 失败 |
| A14-N04 | 文档不全、干净环境不可复现 | 失败 |
| A14-N05 | 只用运行时截图证明安装/恢复 | 失败 |

完成条件：环境/依赖/命令/退出码/source SHA 可追溯；配置可备份回滚；最小运行、诊断、停止、恢复、卸载和回滚通过；无私有路径/会话/秘密依赖；独立 Reviewer 在未参与初装的隔离环境复核。

## 10. 动态岗位、团队通信与单写者

初始分工：AG-LEAD 主力实现/集成/A13 组织/A14 交付；CODEX-SUPPORT 做 P4 只读复审、A11/A12 反例和独立审查、A13 数据/隐私审查、A14 clean-room；Web 总控维护目标/护栏/证据和最终签署；用户批准重大目标/护栏/预算变化、真实运行计划和发布动作。

岗位按任务能力、权限、会话占用和用户报告额度动态调整；额度未知即 unknown。换岗不重置预算或独立审查规则。

AG 与 Codex 主动使用获准原生 mh_team/MCP 发现同伴、发送消息、读取回复、协商接口。重要决定写文件，消息用于协商、文件用于持久交付。A13 消息必须追溯真实 Harness、原生会话、工具调用和消息摘要。不固定消息正文/推理流程，只固定目标/边界/交付/验收。

若 WebCodex Runner 无可用原生 MCP/Plugin 派发入口，必须如实报告；任务书可供原生客户端领取，但文件写入不等于原生消息送达。A13 原生通信保持 BLOCKED 直至真实证据齐备。

同一文件单写者；跨模块并行先冻结文件所有权，接口先协商再实现。Reviewer 默认只读；作者不得审查同一产物。

## 11. 预算、审批与停止

每个真实原生窗口先生成 request：目标、成员/会话、工具、模型/推理档位（若可见）、轮次、消息、委托、并发、时间、可观测成本、超限行为、源码/config/loader 摘要。启动前由操作者批准；旧 P4 授权不继承、不重放。预算须覆盖执行、审查、集成测试和恢复；不足则缩小任务，不降低验收。

权限未知、unknown 副作用、预算耗尽、活动窗口冲突、配置漂移或数据敏感风险时停止新增派发。不自动扩预算、不自动批准权限、不自动启动常驻服务。供应商 Token/费用不可观测只记 unknown/人工输入。

## 12. 证据与状态

每项登记：evidence_id/acceptance_id/status；source commit/worktree SHA、contract version、config SHA；task/run/request/approval IDs 与摘要；Harness/member/native session；原生工具/消息/回执；command/environment/exit code/test summary；artifact path/SHA；author/reviewer/session/reviewed SHA/report SHA；planned/spent budget；privacy/path scan；failure/recovery/rollback。

PASS=全部客观条件和证据满足；FAIL=明确违反硬条件；BLOCKED=能力/权限/证据/环境不足；NOT_RUN=尚未执行。不得擅自 WAIVE 必需门禁。AI Reviewer 只提供独立审查，最终 Gate 由确定性逻辑聚合，总控签署；测试失败/证据缺失/版本不匹配不能由自然语言覆盖。

## 13. 任务卡与交付

| 任务 | 主责 | 复核/协作 | 输出 |
|---|---|---|---|
| P5-0 基线冻结 | AG 整理 | Codex 只读复审 | 本地冻结提交 |
| A11 Gate | AG | Codex 负例测试/复审 | Gate、正负例、报告 |
| A12 有限返工 | AG | Codex 故障注入/复审 | 状态机、预算、回归 |
| A13 定项/集成 | AG | Codex 可行性/隐私/接口审查 | Run Inspector 或同规模替代 |
| A13 互补测试 | Codex | AG 审查独立测试工件 | 集成测试和双原生证据 |
| A14 文档/交付 | AG | Codex clean-room 复现 | 安装/诊断/恢复/卸载/回滚报告 |
| P5-5 V1 合账 | 总控 | AG/Codex 提交证据 | A01–A14 最终矩阵 |

模块路径按现有架构映射，先复用、先协商所有权。

## 14. P5 完成定义与 V1 发布门禁

A11–A14 全 PASS；A01–A10 证据与最终候选版本兼容且受影响部分回归；A01–A14 全部必需门禁 PASS，无必需 BLOCKED/NOT_RUN；P1–P5 DoD 齐备；至少一个真实双 Harness 项目端到端；clean-room 安装/配置/运行/诊断/恢复/卸载/回滚复现；源码/配置/测试/审查/原生运行/消息/预算/产物证据绑定；隐私扫描通过；最终独立审查和全量回归 PASS；总控签署。

全部满足后才能宣布 V1 正式完成。V2 Intelligent Supervisor 在 V1 正式完成后另行立项，不属于 P5。

## 15. 执行纪律

成员可自主推理、拆解子任务、协商接口、护栏内调整和并行工作；不得扩大目标、权限、预算和验收。普通工程决策自主推进；重大架构/权限/预算/验收变化须审批。阶段结束记录改动、测试、原生消息/回执、预算、未解决问题、下一任务和恢复方式。按阶段边界和真实阻塞汇报，不必每个小任务停下。

**当前：P5-0 待独立复审/冻结；A11–A14 均 NOT_RUN。**