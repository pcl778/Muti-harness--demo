# P3 Runtime Integration — 本地协调与 MCP 入口整合
日期：2026-12-14。基线 a9b1e96，仍为开发分支上的独立 P3 实验。V1 原目标、ADR、A01–A06 及权限约束不变。

## Reuse First 核查与决策
初始资料见 docs/research/P3-runtime-reuse-input.md。总控进一步实际读取 AWS CAO main 的 src/cli_agent_orchestrator/services/inbox_service.py（blob ddd9ac1f95ff7cf617ab092333ec4d36715b5d34）、event_bus.py（blob 322c7bc7fbd4aa1ff3f3331f7779106c7b7d149a）、LICENSE（blob 67db8588217f266eb561f75fae738656325deac9，Apache 2.0）。InboxService 每 terminal 锁、状态事件订阅、单 terminal 投递顺序、CAS、并行 background delivery 和 reconcile 是参考机制；Event Bus 使用有界订阅队列，事件可能丢失，因此以持久账本为真相并周期补偿。其 terminal/tmux 输入语义不能替代我们的原生 Adapter；拒绝直接复制整个服务。Symphony 的单 authoritative orchestrator、周期核对及并发控制适用，不采用其自动重试未知副作用；Scion 的 lifecycle/activity 分离适用，等待同伴与任务验收属于后续独立状态；Open Agent Bridge 的 identity/ACK/消息链适用，保留现有桌面原生接入。无第三方源码拷贝或新依赖，仅直接复用 SQLite、官方 MCP SDK、标准库 flock/ThreadPoolExecutor/Event、已有协调账本与 Guard。

## 实现
- coordinated_mailbox.py：独立显式 P3 入口，原隔离验收 MCP server 不变。可信 host manifest 固定 project、worker、harness、runner、native_id，发现范围来自 Coordination 注册；sender 及 parent 由 host/账本绑定。send_message 要求当前 delivery_token；拒绝跨会话、过期、终态、人工接管及不匹配 attempt。调用 send_from_active 在单个 SQLite 事务内写入不可变消息与可调度任务；使用 parent 链和现有跳数/任务预算。支持原生提交先于回执返回时工具已执行的竞态；不存在两套消息账本。这里的 token 是关联凭证，不是 OS 认证；同用户进程对本地 manifest/DB 的直接访问仍属可信宿主边界。Legacy MCP 工具未切换；明确不把旧的 pending 记录自动收编到新调度器。
- runtime.py：POSIX flock 单个 cooperating host，按规范路径锁定 DB 对应 lockfile（不删除），线程池并发上限，一 lane 一原生会话，使用现有 claim/submit/finish/expire/restart；事件提示 Event 与周期补偿，不扫描空队列触发模型。ready 和 prepare 回调需可信 native scope/idle/history 及事件基线；observe 回调必须有界并提供原生终止证据。run 为明确授权的有界同步入口，不安装常驻服务或自动重启。停止后等待已提交 lane 退出并才释放锁；未知或无终态停止并保留账本，后续仅经独立核对处理。OS lock 不等于阻断其他客户端或不合作原生进程，恢复 attestation 不能来自模型，未验证真实 native 进程隔离。单 lane 异常目前全 runtime 保守停止；没有完整 event source 接线/监控、持久等待回复状态、模型资源硬限额、生产 daemon、自动运维或真人接管验收。
- 现有消息的 acknowledged 是 native submission 接受，而不是收件人实际阅读或整体任务通过。coord_tasks.completed 是本轮终态，不是 P4/P5 验收。不得把原生工具成功写入、模型自述、模拟终态或回归数量冒充完整实机闭环。

## 验证
Mac 私有 Python3.12 环境，python -m unittest discover -s tests -q：101/101 PASS，4.752s（88 既有 + 7 coordinated mailbox + 6 runtime）。官方 SDK 两个真实 stdio 进程完成 enqueue/read/reply，原生接收与结束使用测试替身；通过事务回滚、早到发送、会话绑定、重复冲突、过期、接管、跳数限制。真实独立子进程 flock 竞争、并行模拟 native submit、无事件提示补偿、空队列无 native 检查、unknown 不重放、停止后 busy 冻结测试通过。此次未运行新的真实原生 Harness 模型交互/常驻服务；尚未完成端到端 MCP 自主通信、实际接收回执、真实原生崩溃恢复与独立审查。

## 成员任务与接续
本轮总控尝试通过 WebCodex 一次性派发两个真实原生长任务，执行请求被平台安全检查拦截，无成功接受证据。未换入口重试或绕过。总控完成以上独立代码及测试。以下为尚未派发成功的任务定义（不是运行状态）：
- Codex：在原 V1 路线内做 CAO/Symphony 源码核查与最小复用选择，独立审查 runtime.py、接入真实事件和观察器、停止/恢复/进程 fencing；限定独立写入范围，最小实机故障矩阵，验证后提交。
- Antigravity：在原 P3 内做 OAB/Scion 源码核查和复用选择，独立审查 coordinated_mailbox、原生 MCP token 和接收回执、等待同伴与终态分离、原生唤醒与最小权限；核对真实双端闭环与故障反例。禁止修改全局权限、旧项目与非公开接口。每个任务有完整目标、权限、预算、完成定义与验收；不规定推理顺序。
- 总控：完成上述成员任务的实际派发和独立验收；在既有专用项目中先验证短、限额双端新 MCP 实机闭环，再真实故障恢复与 P2/P3 收口；之后按原计划 P4/P5。不得改变 A01–A06，不合并 main 或开启常驻生产运行。
