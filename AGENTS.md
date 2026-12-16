# Multi-Harness 协作约定

> FROZEN · 2026-12-16 已停止开发。下文为历史约定，不再派发或续跑。见[封版状态](PROJECT_STATUS.md)。

适用仓内 Agent，不授予额外权限。规范以[V1 契约](docs/V1_ENGINEERING_CONTRACT.md)、ADR-001–009（[ADR-009](docs/decisions/ADR-009-managed-permission-boundary.md)）和[实施路线](docs/IMPLEMENTATION_PLAN.md)为准。

## 读取路径

1. 常驻：新会话默认只读 `AGENTS.md`，不通读历史文档。
2. 接任务：读[执行队列顶部](docs/EXECUTION_QUEUE.md)、[P5 账本](docs/research/P5-evidence-ledger.md)的阶段状态及角色卡（[总任务书](docs/design/P5-A11-A14-execution.md)、[AG 卡](docs/design/P5-WORK-AG-LEAD.md)、[Codex 卡](docs/design/P5-WORK-CODEX-SUPPORT.md)）。
3. 按需：历史设计与原检查点按需查（[P2 设计](docs/design/P2-detailed-design.md)、[P2-03 结果](docs/research/P2-03-continuous-engineering-results.md)）；涉权限、预算、验收或架构护栏必查契约与相关 ADR（至少 ADR-009）。

## 协作与红线

- 单写者与审查：同工作副本单写者（余者只读或用 worktree）；编码与审查分开，作者不自审同产物。
- 任务与审批：任务须明确目标、护栏、完成定义、验收标准、写入范围与预算；局部调整可自做记录，变更目标、架构、权限、预算或验收须先审批。
- 权限边界：按契约 1.1 与 ADR-009 强制受管资源与准入、保留原生工具/沙箱；硬限制未知或平台不支持必停并如实报告，禁以提示词或审计代强制，禁扩权。
- 工作区与合并：仅用专用开发工作副本、测试会话与分支，不改无关项目、全局 Hooks、认证或非授权目录；未授权不合并 `main` 或推送，未过门禁不宣告完成。
- 隐私禁入仓：私有会话 ID、个人绝对路径、原始日志、凭据禁写公开仓库。
- 防盲重放：原生操作前存请求身份；疑似失败或超时先核对真实状态再定重试，禁盲重放。
- 真实证据：原生会话、通信与人工接管按实记录并留原生证据，禁以自述、工具返回、单测、GUI 自动化、改日志、模拟回执或文件桥接替代；退出写明结果、证据、未决项与下一步。

## 测试

- 现有开发环境：`.local/mcp-venv/bin/python -m unittest discover -s tests -v`（干净环境依赖、测试与复现按 A14 执行）。
