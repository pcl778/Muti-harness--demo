# Multi-Harness Workbench 封版状态

**FROZEN — Development Discontinued / Research Prototype Archived**

2026-12-16 封存研究原型。社区方案覆盖主要需求，停止主动开发与持续适配。未发布 V1，无待派发任务。详见[最终复盘](docs/FINAL_RETROSPECTIVE.md)与[运行说明](README.md)。

| 阶段 | 最终结论 | 依据 |
| --- | --- | --- |
| P1 | 确认范围与权限边界 | [契约 1.1](docs/V1_ENGINEERING_CONTRACT.md)、[ADR-009](docs/decisions/ADR-009-managed-permission-boundary.md) |
| P2、P3 | A01–A06 正式 PASS，含原生收发、接管及恢复 | [C07 签署](docs/research/P2-P3-C07-controller-signoff.md) |
| P4 | A07–A10 正式 PASS，含岗位、预算与断连续跑 | [11 次运行与签署](docs/research/P4-final-controller-signoff.md)，冻结于 `2c37c7d` |
| P5 部分 | A11、A12 本地交叉复审 PASS，测试含模拟执行端 | [版本和反例](docs/research/P5-evidence-ledger.md)，最终代码 `f0545de` |
| P5 剩余 | A13 双端真实项目、A14 干净环境交付、V1 最终签署均 NOT_RUN | 冻结，不以 P4 或本地回归替代 |
| V2、V3 | 远期设想冻结 | [历史愿景](docs/PRODUCT_VISION.md) |

封版在既有 Python 3.12.16 环境执行 323 项测试，全部通过，无跳过。未重跑原生会话和独立实验。长期无人值守、不同环境安装与三端共同隔离没有完整验收。

## 归档索引

GitHub 封版采用脱敏快照。文中的历史提交号对应本地研发记录，部分提交仅在原始备份中可查。REF 代号替代运行编号、私人目录和部分摘要，不能用作命令参数或校验值。源码与测试保持封版原样。

- 本地 main 快进纳入 Codex 与 Antigravity 的集成成果。P2、P3 已汇合于 `2c1dc9c`。封版前的 README、进度和队列原文保存在 `cc9568b`，例如 `git show cc9568b:PROJECT_STATUS.md`。
- 三个 Claude 工作树基于 `9b18822`，独有成果在本机工作树及独立备份，单独检出分支无法还原。实验备份单独保存在本地。
- `claude/repo-review-1d20ae` 保留 E01–E04 早期探索，`claude/mht-e04-c1c2` 保留另一版 Claude 适配与 E01–E05。
- `claude/harness-workspace-governance-d3ab8e` 下的 `experiments/experiment-004/E06-HARDENING-REPORT.md` 记录加固结果，005、006、007 各自的 RESULTS.md 对应 E07、E08、E09。模拟审批与分开的实机小任务均不能证明三方独立协作通过。
- [历史队列](docs/EXECUTION_QUEUE.md)、任务卡和报告中的下一步及授权仅代表记录当时的状态。阶段结论以本页及对应签署为准。
