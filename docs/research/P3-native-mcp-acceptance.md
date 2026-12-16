# P3 双原生 MCP 接入验收（2026-12-14）

用户通过客户端尝试验收，Antigravity 自定义页的独立 MCP 列表显示 0，原会话报告专用 MCP 不可见。后台复查发现 Codex 人工发送的预期消息已经实际写入；Antigravity 尚无消息。此前配置位于项目 .agents/mcp_config.json；官方文档区分 App 管理页面、全局与工作区配置。全局独立 MCP 配置中未注册验收服务器。随后本机原生缓存中已生成三个工具 schema，说明工作区服务器已经被加载。未确认首次不可见的精确时序原因，不将 UI 计数等同会话能力。

在正式 Multi-Harness 原生项目中创建新的 Antigravity 会话，核对原生项目 ID 及工作目录。明确调用完整工具名 mcp_mh_acceptance_mailbox_list_workers，原生 GENERIC 完成记录返回 codex，相关 Stop 终态已匹配。核对旧轮次后，同一会话通过 mcp_mh_acceptance_mailbox_send_message 发送用户此前指定的隔离测试消息，模型报告 pending，原生 Stop 完成，独立 SQLite 查询核对 sender、recipient、message_id、body、state 全部匹配。不是使用 Antigravity 内置 send_message，也没有用结构化结果交接替代 MCP。最终隔离邮箱恰有两条预期 pending 记录（Codex→Antigravity、Antigravity→Codex）。没有人工伪造记录、重复发送、改变权限或全局注册。此轮仅使用原有工作区配置，未更改其内容。配置、真实 IDs 与证据保存在被忽略的 .local 目录；两端实际模型发信已通过。

限制：这证明原生 MCP 发送及 Antigravity 成员发现，不证明 UI 全局列表会显示工作区服务器，也不证明接收方已读取消息。尚未运行本次验收邮箱的自动唤醒投递、接收回执和端到端双向原生 MCP 消息闭环；Codex 持续单工具授权仍待验，测试 worker 身份绑定非生产每会话认证。P3 整体及常驻运行时未通过最终验收。

官方参考：https://antigravity.google/docs/mcp/ 。
