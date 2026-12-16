# P4-W2C-CODEX-SUPPORT · 独立副手任务书

- 执行者：Codex（当前低额度副手）
- 主力作者：Antigravity
- 任务类型：独立复审、反例设计、证据核验；默认只读
- 父任务：Multi-Harness Workbench V1 / P4
- 权威依据：`docs/V1_ENGINEERING_CONTRACT.md`、ADR-001–009、`docs/design/P4-native-team-acceptance.md`、`docs/design/P4-P5-execution-plan.md`
- 当前证据：`docs/research/P4-controller-evidence-ledger.md`

## 总目标

以独立审查者身份帮助 P4 完成 A07–A10 收口。避免重复实现和重复运行已通过的 W2a/W2b 实验；优先找出验收缺口、可复现反例和最小修复建议。对 AG 的源码保持只读，除非另行明确分配一个隔离工作树和作者身份。

## 第一阶段：核验现有证据

只读复核以下实机运行及其原始记录：
- W2a：`REF-009`；
- W2a-ctrl rebalance/pause-resume：`REF-010`；
- W2a-ctrl stop-from-paused：`REF-011`；
- W2b 有界委托：`REF-012`；
- W2b-2 工程产物/版本审查：`REF-013`。

核对 request SHA、started/closed/spent、源码文件摘要、loader/config 摘要、SQLite 完整性、任务/任命/委托、消息事件、原生工具参数/结果、Codex turn、AG transcript/Stop、预算与最终 audit。不要只信控制器摘要或执行者自述。

## 第二阶段：为剩余门禁准备反例

1. **A07：** 验证旧 assignment/epoch 的派发被拒绝且无副作用；rebalance 不破坏在途租约。
2. **A08：** 检查 fallback 是否真正被使用并计入 substitution；确保版本依赖只在客观测试和独立审查批准后派发。
3. **A09：** 对超消息、超委托、超并发和超轮次请求设计有效票据负例；核对拒绝前后所有账本计数零增量。对无法硬控的供应商 Token/费用保持 unknown。
4. **A10：** 检查所谓“网页断开”是否有实际上层断连证据；detached 参数、进程存在或事后日志本身不能证明浏览器/控制连接断开时任务仍继续。

## 审查纪律

- 先复核已有证据，不重跑已完成的真实窗口，不重放旧请求，不创建新授权。
- 在 AG 提交新源码版本和运行证据前，先只读；不修改 AG 拥有的源码、测试和 AG 报告。
- 收到 AG 的真实原生协作消息后，使用原生 `mh_team` 回应并核实读取/终态；若通信入口不可用，明确记录共享文件交接，不得谎称原生已送达。
- 对每个问题给出：复现条件、具体文件/符号、观察结果、预期结果、风险等级、最小修复建议。
- 审查通过必须绑定精确 commit 或源码 SHA/loader digest、测试命令与退出码、真实 run/request 摘要及原始证据。
- 对替身测试和真实原生证据分别标记，不能把 PASS_SURROGATE 写成真实实机 PASS。
- 发现阻断时给出反例并请求 AG 修复；修复后独立重验，不在同一轮里替作者直接改好再给自己签 PASS。

## 交付

写入 `docs/research/P4-native-team-codex-review.md`，不要覆盖历史签署。追加本轮日期、精确核验范围、文件摘要、复验命令、A07–A10 子项状态、反例和最终 PASS/FAIL/BLOCKED/NOT_RUN 决定。

最终结论必须逐项区分代码/单测通过、真实 stdio 协议与替身集成通过、真实 Codex/Antigravity 原生运行通过、A07–A10 整项是否通过。

## 资源边界

- 使用低推理/低额度，先做静态核验和定向测试。
- 不为“看起来完整”重复运行全量实验；只有 AG 修复影响范围时才重跑对应专项与必要回归。
- 不创建新真实原生窗口，不批准工具、预算或配置扩展。
