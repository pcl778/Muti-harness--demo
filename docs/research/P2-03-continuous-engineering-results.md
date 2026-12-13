# P2-03 连续工程实施与验收检查点

日期：2026-12-13。分支 p2/adapter-v0。A01–A03 仍未全部通过，禁止合并 main。

## 本轮实际工作

1. 在 Mac 本地独立 clone 4335556；注册 WebCodex 项目和工作会话。通过 native Codex App Server 创建只读设计会话；通过既有 Antigravity Sidecar 创建独立审查会话。两者均返回实际模型回复，未授权修改项目。Antigravity 审查输入是截断的公开代码片段，因此不能代替完整复审。
2. 将结论收敛为 P2 详细设计：两类状态机、受控单写者、未知回执核对、原生事件/增量读取、能力声明与 A01–A03 门禁。
3. 修复 Codex 空闲时事件积压：持续 reader、独立处理回执/通知/服务器请求、有界条数缓冲、游标缺口显式失败、默认不自动审批。
4. 修复 Antigravity 请求关联：业务 ID 与 bridge 文件名一致；同 ID 同内容观察原回执，冲突拒绝，迟到结果只读核对；实际 create 响应为 response.newConversation.conversationId，已经按观察修正。
5. 增量 transcript：会话/文件身份/字节偏移/锚点，半行不前进、轮换/截断报告 gap；长日志分页。尚不保证检测所有文件改写。
6. 增加进程内 SessionGuard：拒绝并发新发送，重复 ID 返回既有回执，unknown 冻结，接管停止后续派发，明确终止证据后才能释放。它不是跨进程或原生 UI 排他锁。未集成整个控制平面。
7. 新增 Antigravity Stop Hook 观察器原型，按指定工作空间过滤，只记录必要字段，不记录原始提示/错误/私有路径，不要求继续执行。尚未安装到实际 App 环境。

## 验收证据

| 检查 | 代码版本 | 实际结果 |
| --- | --- | --- |
| 持续事件/溢出/审批拒绝模拟回归 | eca0bff | 13/13 PASS |
| 稳定请求 ID、迟到回执、超过 8 MiB 长日志、半行、轮换 | 5cf56ef | 17/17 PASS |
| 真机 CodexAdapter + StdioRpc create/send/read 两轮 | ba3de57 | 同一原生会话两轮 completed，准确回复持久化；PASS |
| 真机 AntigravityAdapter + FileBridge create/read_page/reconcile | ba3de57 | 创建成功、准确回复、同 ID 原生回执匹配；PASS |
| SessionGuard 模拟测试 | 4e57afb | 22/22 PASS |
| Stop Hook 合成输入及完整回归 | 6201f05 | 24/24 PASS，子进程 stdin/stdout 合成契约 PASS |

测试运行于 macOS Runner，通过临时 clone 指定分支执行 python3 -m unittest discover -s tests -v。最后一次 24 tests in 1.456s, OK。Native Codex 使用隔离只读测试目录和 low effort 请求，未独立验证供应商实际推理档位；原生双端实验未改现有工作会话。公开记录脱敏。独立设计报告保存在本地工作空间，不公开原生 session ID 或原始内容。

## 真实阻塞与未完成

Antigravity metadata 实测返回 workspace、project、初始化等配置字段，未发现可靠运行状态；隔离测试会话 transcript 仅有 USER_INPUT、PLANNER_RESPONSE 的 DONE 记录，不证明全部后台任务已结束。故未立即发送第二轮。官方 Stop Hook 文档提供 fullyIdle/terminationReason/executionNum（https://antigravity.google/docs/hooks/），可作为终止证据候选；必须实测 scoped hook、归属、连续调用、其他 hook 继续执行的影响以及 request/turn 关联，不能仅凭 fullyIdle 或文本匹配宣布任务完成。未启用全局 hook 或改写现有 Sidecar。

Codex request ID 的持久账本及跨连接去重、原生 UI 实机接管、连续事件字节限制与连接 epoch、真实断连恢复、Antigravity 第二轮及 terminal evidence、第三 Adapter 扩展与完整独立复审尚待做。模型回复与代码变更不能替代安全权限与验收证据。

## 连续工作队列（从此处接续）

- [ ] P2-06b：部署仅限隔离 Antigravity 测试项目/专用 agent profile 的 Stop Hook；验证实际事件和无全局副作用；若不支持则记录并选替代原生机制。
- [ ] P2-06c：关联受控请求、native input、回复及终止证据；在同一真实会话中通过 Adapter 发第二轮，注入 unknown/迟到事件核对。
- [ ] P2-07：将 SessionGuard 接入实际受控发送入口，完成真实 attach/接管/释放；不把内存锁当跨进程权限。补 Codex 连接 epoch/字节上限。
- [ ] P2-08：第三模拟 Adapter 注册、故障注入、权限/预算边界、可复现测试命令；锁定 P2 验收阈值。
- [ ] P2-09：重新派发独立审查（新代码版本），修复发现、真实 A01–A03 完整测试；证据全通过才合并 main。
- [ ] P3：持久化消息总线、共享记忆及跨进程恢复；只在 P2 基础门禁完成后进入正式集成。

本检查点是恢复输入，不是阶段验收。后续正常技术决策和实验不需要逐项重新征求用户意见；只在突破已确认的总体工程契约时申请审批。
