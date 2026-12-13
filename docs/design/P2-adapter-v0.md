# P2 Adapter v0 开发分支

状态：实验性公共接口与两个适配器映射；不是 A01–A03 完成声明。

- SessionRef 绑定 Harness、Runner、Project 和原生会话 UUID；只有可信控制平面能注册会话。内存登记不是操作系统权限隔离。
- create 接受首条消息：Codex 分为 thread/start 与 turn/start，Antigravity 原生创建接口直接接收首条消息。若创建后首轮投递未知，保留已知 session。
- Receipt 区分 accepted（投递确认）、rejected、unknown；accepted 绝不等价于模型完成。未知结果不重试。
- CodexAdapter 复用 App Server RPC 接口，注入传输函数；已新增最小 StdioRpc 传输，串行请求、初始化握手、有界等待、拒绝服务器审批/工具请求、异常后要求重连核对。生产级持续事件监听、重连/恢复与审批处理尚未实现。
- AntigravityAdapter 复用已存在 Sidecar 文件协议和原生 transcript；metadata 状态未验证时返回 unknown；创建响应 schema 需进一步实测。
- FileBridge 单次原子提交，等待有界。它仅是客户端，不安装或修改现有 Sidecar。请求恢复、持久化 ID 与去重属于 P3。
- 两者通用接口与扩展边界；未验证能力明确为 candidate/unknown。当前默认 Codex read-only，不提供写代码的授权路径。

运行模拟契约测试：`python3 -m unittest discover -s tests -v`（Python 3.9+，标准库）。

单元测试使用模拟 RPC、临时目录和合成日志，不读取私有会话、不调用模型。另在本机隔离测试会话上完成 Codex 与 Antigravity 真实历史读取；见 [本轮实验报告](../research/P2-02-adapter-v0-results.md)。完整 Adapter 发送链路、客户端人工接管、事件游标、独立审查仍需验收。
