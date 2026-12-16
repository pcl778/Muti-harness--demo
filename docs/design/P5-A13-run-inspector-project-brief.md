# A13 默认候选：Workbench Run Inspector

> FROZEN · 2026-12-16 已停止开发。下文为历史约定，不再派发或续跑。见[封版状态](../../PROJECT_STATUS.md)。

- 状态：PROPOSED，待 AG/Codex 可行性与隐私审查后冻结
- 类型：只读 CLI；关联 A11–A14

## 目标
读取指定 Workbench 运行账本或脱敏副本，生成 JSON 和 Markdown 审计报告，呈现任务状态、岗位/成员、消息交接、预算、产物版本、测试、独立审查和 Gate 结果。它不是调度器，不发送消息、不修改任务、不写 SQL、不批准 Gate。

## 输入盘点
AG 先只读检查 schema，Codex 独立复核。只读取实际存在且授权的运行数据库/快照、task/assignment/role/session 脱敏标识、message metadata（默认不导出正文）、budget、artifact refs/SHA、test/review/gate 和 lifecycle 状态。不得假设字段名或补造数据。

## 输出
JSON/Markdown 包含脱敏 run ID、源版本、任务状态/依赖/终态、岗位任命变更、消息方向/确认状态（不含私密正文）、预算 planned/used/unknown、项目相对产物路径/版本/SHA、测试命令/退出码/结果、Reviewer 独立性/被审 SHA、Gate 决定/失败原因、数据完整性和隐私扫描结果。

## 护栏
只读数据源，禁止 DML/DDL；默认不读取 message body、transcript、API key、Cookie、token、私有会话全文；不输出个人绝对路径、私有会话 ID、凭据或原始私密日志；路径限制调用者指定的项目/运行根目录，拒绝路径穿越和符号链接逃逸；输出仅写指定项目相对目录，不覆盖源数据库；未知 schema 显式 unknown/BLOCKED；报告记录源 SHA、工具版本、命令和生成时间。

## CLI 候选
先盘点现有 CLI 后冻结命令，不为命令名重构。候选：inspect <run-path> --format json|markdown、inspect <run-path> --verify、doctor。退出码候选：0 通过；1 明确失败/不一致；2 证据不完整/unknown；3 参数/路径/格式错误。实现前冻结测试。

## A13 验收
两个真实原生 Harness 会话承担互补岗位并双向通信；交付真实可运行 CLI；至少一个真实运行账本脱敏副本用于端到端验证；包含受管文件交接、版本绑定、依赖协作、一次可控失败恢复/局部替代、集成测试和独立审查。Synthetic fixture 仅用于测试，不能冒充真实项目证据。

## 否决条件
若无稳定可脱敏只读查询接口，或必须暴露私密原始日志才能完成，则不得强行采用。AG 提出同规模替代，Codex 独立复核，总控确认；替代项目仍须满足 A13 全部验收。