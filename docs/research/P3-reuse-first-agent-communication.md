# P3 Reuse First：社区方案与自动结果交接检查点

日期：2026-12-14。范围：正式 Multi-Harness 项目。不是 P2/P3 最终验收。

## 1. 候选组件及决策

| 候选 | 可借鉴/复用 | 当前决策和边界 |
| --- | --- | --- |
| Open Agent Bridge https://github.com/kevinArgueta96/open-agent-bridge | MCP/SQLite 通道、原生会话唤醒、conversationId/replyTo、固定模板、relayed 模式 | 重点参考。已读取 production 分支 package.json（blob d42b05af624802af47acbc016cf72c91a492c136，0.1.0、Node>=22）、LICENSE（blob 5f98724943fd19509f03902b3b64e52b095e297e，MIT）、src/client/injection-prompt.ts（blob a3045ad3ba9dd2f8025347f1eb2e71a97a9968b2）。采用其已完成原生结果由控制面自动交接的思想；未复制源码。其 agy CLI 实现用未公开的语言服务接口和运行时凭证，非桌面 App 验证；不复用这部分，不安装全套 Node/WS 运行时。 |
| Hardline MCP https://github.com/sushiHex/hardline-mcp | 持久邮箱、会话 lane、codex queue 空闲唤醒、显式 ack、审查约束 | 后续评估局部唤醒与有界协作；未验证 Antigravity App，不整体替换现有 Adapter。 |
| Local Agent Bridge https://github.com/normcrandall/local-agent-bridge | Codex/Antigravity MCP 注册、协调生命周期、持久恢复 | 参考配置与恢复机制；其安装方案涉及全局服务器/Hook 和其他依赖，不直接运行安装器。 |
| MCP Agent Mail Rust https://github.com/Dicklesworthstone/mcp_agent_mail_rust | 项目邮箱、身份、文件保留租约、审计 | P3/P4 文件并发及协作参考；需独立验证现有安全和恢复契约，暂不引入完整大型运行时。 |
| Agent Relay https://github.com/harinaralasetty/agent-relay | SQLite、身份绑定、限轮次、无模型 self-check | 参考验收设计；作者说明不能直接唤醒已有桌面会话，不满足全部目标。 |
| 官方 A2A SDK https://github.com/a2aproject/a2a-python | 标准任务、消息、事件与产物接口 | 后续外部互操作优先 SDK；本阶段内部消息不宣称 A2A 标准兼容。 |
| 官方 MCP Python SDK + SQLite | 已验证真实协议进程、持久状态与事务 | 直接复用现有依赖和已通过回归的 MessageStore/Dispatcher/Adapter；不自行实现 MCP/A2A 协议。 |

候选除上述明确读取的源码文件外，以公开 README/官方文档调查为主，未运行第三方安装器、未确认全部版本/许可或完成实机对照。因此候选框架尚未被正式选为 V1 运行时。复用决策需要范围、证据、维护和退出条件，不能以 README 声称替代实测。

## 2. 双 Harness 原生排障
- Codex 和 Antigravity 各创建正式项目原生会话，分别派发独立技术设计任务，均真实完成，报告保留 .local/research-reports。两者给出最小权限配置与 profile/plugin 的候选；未擅自修改配置。
- Codex 官方配置 https://learn.chatgpt.com/docs/config-file/config-reference 和 https://learn.chatgpt.com/docs/extend/mcp：支持 enabled_tools、default_tools_approval_mode、tools.<tool>.approval_mode。合法值 auto/prompt/writes/approve，排障报告中候选 deny 不在合法枚举中。可用 default prompt 加单工具授权、严格白名单，先做原生审批/否定测试。未修改全局权限或自动批准之前拒绝的 MCP 调用。
- Antigravity 官方 https://antigravity.google/docs/plugins/ 、https://antigravity.google/docs/build-plugins/ 、https://antigravity.google/docs/mcp/ 支持工作区插件、stdio、enabledTools、tools.<tool>.eager 和按 server/tool 权限配置。实际做两个仅固定返回值的只读插件试验：客户端为二者生成了原生 tool schema；默认加载及 eager 加载的新会话均报告目标工具不可见，原生 transcript 无 tool call。两个会话 Stop 均已核实，临时插件均清理。未修改全局 MCP 或审批。故注册成功与模型工具注入不是一回事，下一步需验证会话 profile、项目自定义能力和授权作用域。不能将 schema cache 当成调用成功。

## 3. 可执行的阶段性替代：预先授权的结果交接
参考 Open Agent Bridge 的 relayed 设计，扩展已有 Dispatcher 的 Route.handoff_instruction 可选模式。普通路由仍只发送 MCP 读取通知；仅可信控制面预先选定的工作流结果交接路由，可把已经完成并经程序校验的结果数据作为有限 JSON envelope 投递给目标原生会话。正文上限 4096 UTF-8 bytes，可信任务说明上限 1024 bytes；模型输出不能指定路由或权限。使用现有 SQLite、claim、request ID、intent/receipt、SessionGuard；未知结果保持隔离。不是让控制面代为执行被拒绝的任意 MCP 调用。

首次实机尝试因 Codex fresh create 未通过项目校验而停止。核对原生项目列表、SQLite 零消息及 Antigravity READY/Stop。额外只读 native thread/start/read 探针复现：start 的 projectId 正确，首轮持久化前 read 的 projectId=null、cwd 正确且 turns=[]。修复 adapter.py：仅对本次创建且身份、非 ephemeral、cwd、空历史均匹配的线程允许首轮提交；不同的非空项目ID、错误 cwd、已有历史或身份不符拒绝。普通 attach/send 仍要求项目ID。之后新建独立 Codex 测试会话，复用已核对的 Antigravity READY，不盲重发。

真实本地自动往返：Codex 生成两整数 JSON；控制程序验证字段、范围，持久化并通过 Dispatcher 交给 Antigravity 原生会话；核对唯一 Stop 及算术结果后将返回结果持久化、自动交给原 Codex 会话；核对 native turn/completed、持久化历史与最终 JSON。固定上限四个有效原生模型轮次（含准备轮），两条消息均 acknowledged、两次原生派发记录均 accepted。网页端没有逐条中继。未调用任何 MCP send 或改变审批。实际整数与会话ID保留本地私有 run.json。本实验为预定工作流自动结果交接，并非模型自主选择目标的 MCP 消息或标准 A2A 协议；不证明跨进程常驻调度或真实同时执行多个长任务。

## 4. 回归及接续
Python 3.12 私有环境：python -m unittest discover -s tests -q，72/72 PASS（本轮新增 2 项 bounded result route 测试、1 项 fresh project first turn 测试，原 69 项保持通过）。实际原生自动往返 PASS。当前运行器实验脚本为一次有界本地任务，不是常驻服务；持久记录和代码保留。A01–A03 仍需真实人工接管与独立收口；A04–A06 仍需真正 MCP 双端自主发送、回复链、持久并发调度、超时及重启恢复。

下一步：优先使用官方原生单工具审批和项目插件/profile 能力完成最小权限授权，测试中不得用全局 approve、伪造只读标注或提取凭证替代授权。继而将真实 agent-originated message 与结果交接明确区分，复用现有队列和 Guard，实现本地持续派发与有界并行，并独立验证；不能把这一次固定往返当作 P3 完成。
