# P4-W2C-AG-LEAD · 主力执行任务书

- 执行者：Antigravity（当前主力）
- 独立审查者：Codex（只读副手）
- 父任务：Multi-Harness Workbench V1 / P4
- 验收范围：A07–A10 剩余子项
- 权威依据：`docs/V1_ENGINEERING_CONTRACT.md`、ADR-001–009、`docs/design/P4-native-team-acceptance.md`、`docs/design/P4-P5-execution-plan.md`
- 当前证据：`docs/research/P4-controller-evidence-ledger.md`

## 总目标

在不偏离 Multi-Harness Workbench 产品定义和 V1.1 工程契约的前提下，完成 A07–A10 剩余缺口，使 P4 可以被独立复审并正式收口。你可以自主规划实现顺序、拆分子任务、选择复用方案，并通过原生 `mh_team` 与 Codex 协商、交换结果和请求审查；不要等待总控逐步指定每个代码动作。

## 必须完成的结果

1. **A07：** 在真实 rebalance/换岗后，证明旧 assignment/epoch 不会再获得新派发；旧票据拒绝必须发生在原生副作用之前；在途租约保持原归属。
2. **A08：** 保留 W2a 并行、W2b 委托、W2b-2 版本绑定产物与独立审查证据；补一次受控 primary 不可行→fallback 合规替代。替代计数准确，不能放宽目标、权限或测试。
3. **A09：** 通过有效票据实际触发超消息预算、超委托预算和超并发请求拒绝；补齐拒绝前后账本对比，证明零消息、零派发、零任命、零预算扣减和零原生调用。轮次边界已有实机证据，核对是否还需补充拒绝尝试。
4. **A10：** 证明上层网页/控制连接实际断开后，本地已批准任务继续执行并留下持久证据；已有 pause→resume 与 stop-from-paused 证据保留，不重复做无价值实验。

## 护栏

- 先读当前代码、报告和 controller ledger；保留当前工作区已有修改，不 reset、不覆盖、不重放 W1/W2 历史请求。
- 复用现有 `TeamOrchestrator`、`LocalTeamService`、`p4_channel`、受管 artifact API、SQLite 账本和原生 Adapter；不平行创建第二套调度器。
- 当前已有的 P4 代码和测试先做最小增量修复；文件所有权以本任务书为准，AG 负责源码和 AG 报告。
- 不修改 `.agents` / `.codex` 全局配置、全局 Hook 或其他项目；不把模型提示词、MockAdapter、stdio 替身或测试日志当作真实原生证据。
- 不要求全控制第三方 Harness 的所有内置工具；遵守契约 1.1 / ADR-009 的受管资源、任务准入和原生权限适配边界。
- 真实运行前生成全新隔离目录、精确 request、SHA-256、源码/配置/loader 摘要和预算；旧窗口授权不得继承。预算/工具范围须先由操作者明确批准。
- 对未知投递/终态先只读核对，冻结 unknown，不盲目重试。
- 当前资源优先级 AG 主力、Codex 低额度副手；不得因额度紧张减少必需验收。

## 自主执行方式

- 先自主评估 W2C-1 到 W2C-4 的依赖，选择最小、可独立审计的运行窗口。
- 可以向 Codex 发起技术咨询、协商验收反例和交付独立审查；消息正文由你们根据真实问题自行决定，不硬编码消息序列。
- 至少让 Codex 对关键设计/风险给出独立意见；不要让 Codex 修改你正在写的同一源码文件。
- 每完成一个可验证子项，更新 `docs/research/P4-native-team-ag-report.md`，记录源码版本、文件 SHA、request 摘要、原生会话/工具/终态、数据库账本、预算、测试命令和退出码。
- 完成后主动通知 Codex 做只读独立复审；根据反例修复，再复验。

## 文件所有权

AG 可写：
- `multi_harness/scheduling/orchestrator.py`
- `multi_harness/scheduling/p4_live.py`
- `multi_harness/scheduling/p4_channel.py`
- `multi_harness/scheduling/p4_engineering.py`
- `multi_harness/project_mailbox.py`
- `tests/test_p4_orchestration.py`
- `tests/test_p4_live_integration.py`
- `docs/research/P4-native-team-ag-report.md`

Codex 对上述文件只读；Codex 仅写自己的独立审查记录。

## 资源与停止条件

- 先完成代码/替身测试，不启动常驻服务。
- 每个真实窗口建议不超过 2 个专用会话、并发 2、300 秒、零自动重试；轮次/消息/委托上限按具体反例最小化。
- 这些是建议上限，不是现成授权。每个窗口必须呈报精确批准摘要、工具白名单、模型/推理档位和预算。
- 出现配置/loader 漂移、无有效原生票据、越权、unknown 副作用、活动授权冲突或预算耗尽时立即停止新增派发并记录。
- 不得自行批准新工具、扩大预算、改变验收标准、开启自启动或永久常驻。

## 完成定义

- A07–A10 每个子项都有真实证据或明确的自动化硬门禁证据；未覆盖项保持 BLOCKED/NOT_RUN。
- P4 全部门禁有可复核的 PASS/FAIL/BLOCKED/NOT_RUN 状态，不把单次 run audit PASS 等同 P4 PASS。
- 全量测试、P3 native audit、AG 自检通过；Codex 独立复审 PASS；总控完成 A07–A10 合账。
- 更新下一步 P5 交接，未经总控合账不得宣布 P4 收口或开始 P5 正式实施。
