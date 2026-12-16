# P2/P3 正式项目实机通信与 MCP 检查点

## P2 实际成果
- 新建独立项目专用 Antigravity Sidecar，使用官方 projectId 配置；保留原有 WebCodex Sidecar。创建后以 metadata 验证目标项目及精确工作区；send/metadata 执行前也验证范围。仅增加自己的全局配置条目，不授予额外工具审批权限。
- 仅正式项目设置 Stop Hook，记录 managed request 的最小必要字段，不记录原始用户提示、不请求继续。实际安装文件和路径、会话映射保存于 Git 忽略的 .local；其他项目及全局 Hooks 未变更。
- 首轮真实消息和 Stop 已出现，但原生 USER_INPUT 具有 USER_REQUEST/ADDITIONAL_METADATA 包装，原关联规则保守拒绝。读取原生证据后增加严格、限定格式的匹配，原始 Stop 输入指纹仍须相等；同一会话核对第一轮并完成第二轮，两轮真实回复和 fullyIdle/NO_TOOL_CALL 证据匹配。
- 增加 CorrelatedStop 与 SessionGuard.observe_ag_stop，避免编造 Antigravity native turn ID。第三轮实机验证管理接管阻止新发送、真实 Stop 与消息指纹匹配、管理层释放与重新取得所有权。
- 尚不等价于真人在客户端输入后续接、实时 UI 同步、跨进程排他或 P2 全门禁通过。正式独立完整复审仍待做。

## P3 实际成果
- 找到本机既有 Python 3.12.16 与 uv，创建私有虚拟环境，官方 MCP SDK 1.29.1 兼容试验，锁定全部依赖。不改系统 Python，不启用外部网络监听。
- mcp_mailbox.py 使用官方 FastMCP stdio；独立进程启动参数绑定测试 worker 身份，工具只有 list_workers/send_message/get_message。双真实 SDK 客户端经两个 stdio 服务端、共享 SQLite 完成双向往返。这里的客户端是测试程序，不是两个原生模型。首次测试发现无类型 dict 返回不产生 structuredContent，改为明确 dict[str,str] 后通过。
- 原生 Codex 在用户建立的正式项目中通过临时进程配置发现三个 MCP 工具，真实模型尝试 send_message，被原生审批策略拒绝，数据库零写入。未自动批准。
- Antigravity 在正式项目通过专用 Sidecar 启动真实模型，临时工作区 MCP 配置未被该原生会话发现，原生 Stop 正常、数据库零写入。已删除本次未改动的临时 MCP 配置，不改全局 MCP 设置。需验证 App 项目注册/审批或专用 profile/插件方式。
- dispatch.py 提供持久 claim、原生路由及 request ID、intent/receipt 账本、SessionGuard、接受回执和消息确认分离、失败隔离。派发通知仅携带有限元数据及读取票据，不把大正文拼进模型提示。真实原生投递尚未集成。MCP worker 身份依赖可信宿主固定配置，非 OS 隔离；生产每会话身份、权限与跨进程租约仍待设计。
- 新项目 Antigravity 审查会话已返回独立定向意见及真实 Stop，但长输入完整关联未通过，不能视为正式审查验收。采纳重复 native route 检测、早读/ACK 竞态修复（本次投递票据限定收件人、未过期 claim、intent/accepted、未知状态拒绝）、保留已知回执与异常时 intent 转 unknown。预提交失败保守隔离可能牺牲活性；跨进程互斥、明确未提交释放、恢复执行及完整审查仍待做。

## 验证
在正式 Mac 项目，使用私有 Python 3.12 环境运行 python -m unittest discover -s tests -q：69/69 通过，2.573 秒。包含原有 56 项集成回归、实际 MCP 协议进程测试、包装输入校验、原生 Stop 关联 guard 模拟测试、持久派发与失败/身份/早读测试。独立实机证据见以上，不以测试数量宣称 P2/P3 全阶段完成。

## 后续
1. P2：实际客户端人工接管、实时刷新与同会话后台续接；最新版本完整独立审查及 A01–A03。
2. P3：通过原生受支持方式为专用 mailbox 工具完成最小权限授权及 Antigravity 工具发现，不静默降低审批门禁；真实两端直接消息闭环、持续本地派发进程、恢复和持久租约。未决结果不得盲重发。
3. 本地开发分支保持未发布，未合并远程 main。

参考：https://antigravity.google/docs/sidecars/ 、https://antigravity.google/docs/hooks/ 、https://antigravity.google/docs/mcp/ 、https://github.com/modelcontextprotocol/python-sdk 。
