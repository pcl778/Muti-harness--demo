# P2-04 自举式多 Harness 协作检查点

日期：2026-12-13。分支 p2/adapter-v0。代码验收快照 a235220ca28f8b6bc94ecbbbe75fc40a026da803。P2 A01–A03 尚未全部验收，未合并 main。

## 1. 使用系统建设系统（真实工作链路）

- 网页 ChatGPT 担任总控，经 WebCodex 派发原生 Codex 持久化会话，在独立工作副本内只修改 codex_rpc.py、test_codex_rpc.py。任务完成后取得真实 diff，独立运行 27 项测试通过，核对范围后将代码整合到分支（a6e10e2）。
- Antigravity 原生会话独立分析 Hook 作用域与终止证据，并在另一原生会话审查 Codex 实际代码片段，发现同步审批回写导致读线程阻塞、关闭竞态等风险。输入代码片段有截断，不能视为完整独立复审。
- 网页总控将 Antigravity 审查意见中继到同一 Codex 工作会话。原生请求已接受，但返工超时；重新读取确认该轮 interrupted，工作副本与上一版提交一致。未盲目重发或合并半成品。
- 总控接管局部返工，使用独立有界 reader/writer、非阻塞 POSIX pipe、强类型 epoch 游标、明确错误及关闭测试修复问题。无需新 Supervisor，不改变 V1 契约。
- 当前是真实跨 Harness 产物/审查意见的**总控中继**，不是 P3 自主 MCP Message Bus。协作纪律固化于 AGENTS.md，后续逐步迁移已验证的确定性操作。

## 2. 本轮交付与证据

| 项目 | 代码快照 | 结果 |
| --- | --- | --- |
| Codex worker 事件字节/帧上限、连接 epoch | a6e10e2 | worker 27/27，合并后回归覆盖 |
| 第三 Adapter 注册、扩展权限与预算 | 2377c06 | 28/28 |
| 专用 Hook 工作区生成、候选 Stop 关联规则 | 6ec98b0 | 合并回归通过；仅合成事件 |
| 两类 native scope 只读验证 | a22cc3e | 38/38；Codex 真实会话身份、resume、受控发送、管理接管 fence、完成证据、释放、跨连接游标拒绝 PASS |
| 真实 Codex model_config 扩展 | 4512629 | 39/39；真实配置字段及预算门禁 PASS，不证明实际供应商计费/推理档位 |
| 非阻塞 reader/writer、背压、关闭、畸形回执、强类型游标 | a235220 | 43/43 PASS，1.680s；同原生测试线程重连、发送、终止事件、持久化回复及跨 epoch fence 实机冒烟 PASS |

回归命令：python3 -m unittest discover -s tests -v。最后一轮由于 Mac 到 GitHub 一次 TLS 错误，经 GitHub connector 读取固定 commit 的全部模块/测试文件并写入隔离快照，先运行 43 项发现一处旧整数游标测试未迁移；修正调用为带 epoch 的游标后 43/43，全体原有要求未放宽。随后同源码快照执行真实 Codex 冒烟成功。公开报告省略 native IDs、真实路径、原始日志。

## 3. 边界及待办（下一轮无需重新讨论总体设计）

- P2-06b：已生成独立 Antigravity Hook workspace 及 Stop observer；已核对现有 Sidecar 所属原生会话实际绑定两个日常目录，故**未修改全局 hook、日常目录或现有 Sidecar**。官方 App 项目创建说明使用项目界面；CLI 的 --new-project 不保证与桌面 App 会话互通。须通过支持的方式将独立目录绑定专用原生 App 项目，验证实际 Hook 触发和 Stop/输入/请求 ID 关联。只收到 DONE 回复不能证明终止。参考 https://antigravity.google/docs/hooks/ 与 https://antigravity.google/docs/projects/ 。
- P2-06c：依据真实 Stop 事件完成 Antigravity Adapter 受控续发；候选关联器要求原生回执、唯一 managed request marker、增量 transcript 中唯一对应用户输入、未消费的新 Stop、fullyIdle、非 continuation、明确终止原因、已确认作用域和控制面所有权。该关联器当前仅合成测试通过；未知/冲突不解除发送冻结。
- P2-07：原生客户端真实人工接管/继续会话仍待验收；管理层模拟接管不等于 UI 用户接管。持久租约和跨进程恢复归 P3/P4，不可宣称已实现。
- P2-08：第三种 Adapter 和真实只读 Codex 扩展的局部门禁通过；需冻结完整 A02/A03 验收与故障规模。当前 POSIX 传输仅 Mac V1；其他系统需适配验证。仍需对新版本独立完整复审与真实压力实验。
- P2-09：完成 P2 独立审查与 A01–A03 全部强制验收，才合并 main 并进入 P3 正式集成。未验证的原生能力不能通过模拟或臆造状态替代。

本轮全部已派发任务均到达观察到的终态；返工超时已核对中止，未遗留需要盲重试的任务。当前设计与代码已持久化，但网页总控不存在无限后台循环；后续用本地控制平面承担持续执行正是产品目标。
