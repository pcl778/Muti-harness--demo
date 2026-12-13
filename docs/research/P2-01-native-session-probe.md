# P2-01：原生会话接口调研与最小实验

日期：2026-12-13。对应契约 A01–A03。本轮仅为初步技术证据，不代表 P2 验收通过。

## 需求与候选比较

| 方案 | 支持与限制 | 初步结论 |
| --- | --- | --- |
| Codex App Server | 官方 JSON-RPC 接口，支持线程生命周期、turn、事件及审批。需要验证与现有 VS Code 会话的持久化与活跃会话兼容性。 | 优先候选 |
| Codex SDK/exec/既有队列 | SDK/exec 适合程序化任务；既有队列已用于原生投递。不能仅因 resume 成功便认定与桌面活跃会话互通。 | 对照与兼容候选 |
| Antigravity Sidecar + agentapi | 官方扩展入口，可创建会话、向已有会话投递、记录调用事件；在 Sidecar 内使用原生身份。 | 优先候选 |
| Antigravity Hooks + Transcript | 文档提供会话标识、生命周期事件、落盘记录；须核实增量读取、完成语义、权限、版本及恢复。 | 回复/事件读取候选 |
| Antigravity ACP | 官方 ACP 文档说明 CLI/ACP 会话可恢复，但 App/IDE 保存的会话不在其会话列表中。 | 不作为桌面会话主适配路线 |
| GUI 或直接改写原生会话文件 | 不符合原生接口、稳定性与非侵入护栏。 | 排除 |

来源（2026-12-13 核查）：
- https://developers.openai.com/blog/codex-as-a-platform
- https://developers.openai.com/siwc/token-sharing-open-source/codex-app-server （仅参考协议；不复制或提取认证凭据）
- https://antigravity.google/docs/sidecars/
- https://antigravity.google/docs/hooks/
- https://antigravity.google/docs/ide/extensions/acp/
- https://github.com/openai/codex （上游源码；正式引入代码前核查具体版本和许可证）

## 实机实验 E01–E03

| ID | 方法 | 观察结果 | 结论 |
| --- | --- | --- | --- |
| E01 | 在已连接的 macOS Runner 中检查已安装 Codex 与 agentapi 的帮助接口 | VS Code 扩展中发现 Codex CLI 0.177.4、0.177.3 等；app-server --help 成功；agentapi 提供 new-conversation/send-message/get-conversation-metadata | 两种原生入口存在；不证明完整收发 |
| E02 | 临时独立 CODEX_HOME，启动已安装 Codex 0.177.4 app-server；通过 stdio 发送 initialize、initialized、thread/list；结束后删除临时目录 | initialize 成功，thread/list 成功，隔离目录中线程数量为 0 | 协议握手与只读线程查询通过；未调用模型、未接管既有会话 |
| E03 | 仅对之前已创建的 Antigravity 测试会话重读原生 Transcript，不访问其他会话 | 4 条记录，2 条 USER_INPUT，2 条 DONE 的 PLANNER_RESPONSE，原测试回复匹配；现有桥接 readiness 文件为 true | 既有测试会话回复可重复读取；readiness 文件不证明当前进程健康 |

无新认证、无凭据导出、无 GUI、无现有桥接配置修改。为保护公开仓库，证据仅保留版本和脱敏摘要，原生会话 ID、真实路径与日志不公开。

## 下一轮实验（未执行）

- E04：选择独立测试项目，用已授权 Codex 身份创建真实测试会话，验证两轮消息、回复事件和原生客户端可见/人工接管；不从其他进程提取认证信息，不并发接管活跃会话。
- E05：Antigravity 测试会话进行消息收发和增量读取，核对事件与 transcript；模拟部分 JSONL 写入、截断/旋转和重启。
- E06：明确每种原生接口的能力矩阵（创建、定位、发送、历史、事件、状态、取消、模型及推理档位），区分 supported/unsupported/unknown。
- E07：验证未知投递、重复请求、会话隔离、权限、人工接管；禁止通过修改原生日志模拟收发。

## 初步详细设计边界

统一接口仅定义外部语义，适配器不拥有调度或扩大权限的权力。会话键由 provider + runner + native_session_id 构成，附项目/Worker 注册绑定；通用操作应返回可追踪请求 ID、结果、事件游标及错误/未知状态。事件区分投递确认、真实用户/助手消息、原生执行终止、验收通过。未知副作用先核对，不自动重发。扩展能力独立声明且受同一策略约束。

当前仍需验证 Codex 原生客户端真实会话互通及 Antigravity 的完成事件/恢复能力，故不冻结最终 API schema、第三方依赖或宣告 A01–A03 通过。下一步先完成 E04–E07 的隔离实验再正式实现 Adapter。
