# P2-02：Codex 原生双向通信与 Adapter v0 实验报告

日期：2026-12-13。分支 p2/adapter-v0。对应 A01–A03，尚未达到完整验收。

## E04 原生 Codex 双向通信

环境：已连接 macOS Runner，VS Code 扩展内 Codex CLI 0.177.4，原生 App Server stdio，使用独立测试目录和 read-only sandbox，未复制凭据、修改现有配置或调用 GUI。只发送要求输出固定短文本的测试消息。

1. 首次实验成功创建持久化原生线程，并收到 turn/start 确认。35 秒内未获得完成事件；执行有界中止。
2. 启动新的 App Server，通过 thread/read 核对该原生线程，确认 1 个 interrupted turn，仅有 userMessage，未产生预期回复。未盲目重放。
3. 对同一线程执行 thread/resume，确认原生 ID 相同。使用 low 推理档位请求（是否实际执行该档位未独立观测），两轮新消息先后取得 completed 事件。
4. 分别通过 thread/read(includeTurns=true) 验证对应 turn 的实际 assistant 内容与预定测试标记完全一致。退出码 0。

结果：创建、原生线程重新连接及两轮真实收发已通过。本机 VS Code UI 是否能打开并继续此测试会话尚未验收；不能等同 A01 整体通过。首次超时原因未确定，不能据此认定低推理档位解决了问题。

## Adapter v0 实现

- multi_harness/adapter.py：统一会话/消息/回执契约，Codex RPC 映射，注册范围与未知结果处理。
- multi_harness/codex_rpc.py：最小串行 stdio 传输；请求超时后标记连接不可用，拒绝自动批准服务器请求；不是完整事件订阅器。
- multi_harness/antigravity.py：复用已有 Sidecar 文件协议与原生 transcript，原子发布且不自动重试，未知 metadata 状态明确呈现。
- tests/：模拟契约、传输、超时、范围检查与合成日志测试。

## E08 代码验证

代码提交：9b8382d3b467d3bdf64f32814278f177bc49d661（后续报告/设计文档提交不改变此代码）。

在 macOS Runner 临时目录 clone 上述开发分支并运行：

```text
python3 -m unittest discover -s tests -v
Ran 11 tests in 1.173s
OK
CodexAdapter real persistent history: PASS
AntigravityAdapter real persistent history: PASS
```

11 项单元测试全部通过。额外通过真实 StdioRpc + CodexAdapter.history 读取 E04 原生会话的两轮已验证回复；通过 AntigravityAdapter.history 读取之前隔离测试会话的两轮真实回复。仅访问指定测试会话，不读取其他历史，不在本轮历史验证中再次调用模型。公开报告脱敏，不包含原生会话 ID、私有路径、认证或原始日志。

## 限制与下一步

- 完整 Adapter create/send 的实机链路尚未复测（E04 通过独立探针，而非 Adapter 封装）。
- Antigravity create 响应 schema、完成事件与 metadata 状态映射未确定。
- 目前内存注册不是 OS 权限隔离；FileBridge 请求 ID 与 Receipt 尚未持久关联；未实现跨进程幂等/恢复、事件增量订阅、取消、模型控制与接管仲裁。
- StdioRpc 仅为有界串行探针，长任务持续事件处理仍需工程化。
- 尚未运行独立 AI 审查、人工接管和第三 Adapter 扩展验收。开发分支不合并到 main，直至相应门禁通过。

下一步：基于 v0 完成 E05–E07，真实发送/读取与请求关联、连续事件处理、接管及异常验证，再进入 P3。A01–A03 仍处于部分验证，未标为通过。
