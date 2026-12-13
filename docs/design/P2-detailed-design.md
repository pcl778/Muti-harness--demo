# P2 原生 Harness Adapter 详细设计（迭代基线）

日期：2026-12-13。状态：详细设计迭代中，A01–A03 未完全验收。
依据：[V1 总体工程契约](../V1_ENGINEERING_CONTRACT.md)、ADR-005、P2-01/02 原型证据。

## 1. 独立设计与审查

本轮通过现有 WebCodex/原生接口启动两个独立、持久化的原生会话：
- Codex：对 p2/adapter-v0 的 4335556 快照做只读协议设计，提出会话/turn 状态机、请求关联、单写者、事件恢复与验收矩阵。
- Antigravity：对同一版本的公开代码片段做独立审查（部分代码截断，不能替代完整审查），识别两个高优先级缺陷：Sidecar 文件 ID 与业务请求 ID 脱节；8 MiB 全量 transcript 限制导致长期会话无法增量读取。另指出 metadata/完成事件未映射、并发写和接管风险。
- 两个 native turn 已取得实际模型回复；结果在本地审查工作空间保留。公开仓库仅记录脱敏结论，不提交私有会话标识及原始日志。设计者与实现者仍须在新版本上独立复审。

## 2. 模块边界

Adapter 是确定性的 native protocol translation，不是第二套 Harness 或 Supervisor。公共接口服务于上层控制平面；不能以伪造原生状态掩盖不支持能力。V1 优先 Python 标准库和已存在 App Server / Sidecar，不引入 ACP/A2A 大型运行时；保留扩展能力接口。

| 操作 | 语义 | 当前证据与限制 |
| --- | --- | --- |
| create(project,prompt,request_id) | 创建原生持久会话并提交初始输入；返回可知 session 和 receipt | Codex 两阶段创建；Antigravity 单操作，实测响应字段 response.newConversation.conversationId |
| attach(ref) | 验证已有登记会话、原生身份与项目归属；只读附着与写入恢复须分开 | Codex thread/read、thread/resume 已原型验证；Antigravity 任意既有会话的项目归属待验证 |
| send(ref,prompt,request_id) | 提交到同一原生会话；回执不表示完成 | 两种原生接口已验证；统一 Adapter 完整实机发送待复测 |
| history/read_page/events_since | 返回原生消息及可追溯游标，保留来源；缺口显式上报 | Codex RPC event cursor 连接局部；Antigravity transcript byte cursor，文件变更检测；P3 负责持久保存 |
| status | 原生状态与控制面状态分开 | Codex 线程/turn 事件；Antigravity metadata 枚举待实测，不臆造完成 |
| reconcile(request_id) | 只读核对既有原生证据，不新发 | FileBridge 同 ID 读取结果；Codex 未决请求需结合 turn ID 和 native history；无唯一证据保持 unknown |
| takeover/release | 停止管理派发，确认已运行任务，显式释放后恢复 | 原生客户端可能直接写入；控制面不声称能阻止人类客户端写入。真实人工接管仍需单独验收 |
| capabilities/extension | 统一声明 verified/candidate/unsupported/unknown；原生特色可保留 | 不支持的能力不执行；第三 Adapter 的注册与独立权限测试待做 |

## 3. 两个状态机

会话管理状态：UNREGISTERED → OBSERVING → MANAGED_IDLE → MANAGED_BUSY → MANAGED_IDLE。出现未知结果、断连、事件缺口时进入 RECONCILING；身份不明或安全风险进入 BLOCKED。人工申请接管后进入 TAKEOVER_PENDING，禁止新增自动投递；已运行 turn 安全终止或被确认后进入 HUMAN_OWNED。显式 release、验证无活跃执行及核对历史后才能恢复 MANAGED_IDLE。关闭连接不等于删除原生会话。

请求状态：INTENT → SUBMITTING → ACCEPTED → RUNNING（仅有可靠 native evidence 时）→ COMPLETED/FAILED/INTERRUPTED。明确参数错误可 REJECTED；超时、异常、断连或不确定副作用进入 UNKNOWN，核对后才可转换。结果不明不得盲重发，不能以相同 prompt 或时间接近作为唯一匹配依据。验收 PASS 由 P5 决定，不能由 adapter receipt 推断。

同一会话仅允许一个受控写入者和一个未完成的受控 turn；共享 project/role 不自动授予发送权。进程内互斥只是 P2 原型；跨进程写入租约、持久 request ledger 和恢复由 P3/P4 承接。若外部客户端能绕过管理层直接发消息，必须将其视为接管/竞争风险，不能承诺 OS 层独占。

## 4. Request identity 与事件

统一 request_id 为 32 位小写 hex，预先生成。Antigravity FileBridge 使用该 ID 作为 native bridge 文件名；原子写入 hash 意图后仅首次发布，重复相同请求只读已有 receipt，不重发，内容冲突拒绝。崩溃发生在 intent 与 publish 之间时保持未知，等待核对；不能宣称 exactly-once。Codex App Server JSON-RPC id 为连接局部；上层 request_id 与 threadId/turnId 映射应记录，未获 turnId 时须冻结并核对，不假定原生支持幂等键。

Codex：常驻 reader 与独立有界 writer 负责响应、通知和服务器请求分发；不自动批准；事件缓存同时限制条数及字节，帧大小和写队列有界；强类型 EventCursor 包含 connection epoch，拒绝旧连接游标；溢出、断开与协议错误明确 gap；重连后 thread/read 核对。当前传输实现仅 POSIX（Mac V1），自动重连退避、持久游标和跨进程请求账本仍未实现；最新非阻塞实现的全量回归已通过，完整新版本独立复审待完成。

Antigravity：增量读取 JSONL 完整行，游标包含会话、设备/inode、字节偏移、前缀锚点；半行不前进，文件轮换/截断或锚点变化明确 gap。单记录超出读取边界时显式报告，不能跳过。完整历史兼容接口仍有内存上限，长会话使用分页。DONE 的 PLANNER_RESPONSE 仅能证明记录完成，不能一概等同整个 Agent turn 完成；须验证 hooks/metadata 与原生 turn 关联。

## 5. 测试矩阵与实施顺序

| 子任务 | 验收条件 | 当前状态 |
| --- | --- | --- |
| P2-03 设计审查 | 原生双 Harness 独立反馈、风险排序、详细设计文档 | 初步完成，需针对新代码复审 |
| P2-04 事件传输 | 空闲消费、事件溢出显式 gap、无自动审批、超时后需核对 | 已实现条数/字节/帧边界、强类型 epoch 游标和独立写入；早期版本实机两轮通过，最新版本 43 项全量回归通过；持续压力及独立复审待验 |
| P2-05 请求/增量读取 | 稳定 ID、迟到回执、冲突拒绝、长日志及半行/轮换 | 已通过迟到回执、冲突、分页/半行/轮换测试；Antigravity 真机请求关联通过 |
| P2-06 真实双端 Adapter | 真实 create/send/history、同会话续发、可追溯回执、明确原生状态 | Codex 完整两轮通过；Antigravity 创建、真实回复与回执核对通过，终止状态及续发待验 |
| P2-07 受控写入/接管 | 同会话并发拒绝、unknown 冻结、接管停止投递、显式 release | 进程内 SessionGuard、原生 scope 校验及 Codex 实机受控发送/接管管理/释放/重连已验证；跨进程持久锁及原生 UI 人工接管待验 |
| P2-08 扩展与故障验收 | 第三模拟 Adapter 无须改核心；权限、未知能力、断连、重复、缺口测试 | 第三模拟 Adapter、真实 Codex model_config 扩展及预算门禁通过；完整故障矩阵待冻结与验收 |
| P2-09 独立复审与收口 | 全部强制 A01–A03 验收、回归、证据归档，才合并 main | 未通过 |

建议测试规模：每种真实 Adapter 3 个隔离会话、每会话至少两轮（来自 Codex 设计建议，尚非已批准数值阈值）；先最小双端实验，按结果冻结正式规模。安全及正确性场景均要求全部通过，不以成功率掩盖错投或越权。原生客户端人工接管必须有真实证据，不以模拟代替。

## 6. 下一动作与停止条件

P2-05 回归通过，P2-06 部分通过。优先验证 Antigravity Stop Hook 真机触发及 request/turn 关联，再做受控续发、接管与 P2-08。已增加仅记录最小元数据的 Stop Hook 原型；官方资料：https://antigravity.google/docs/hooks/。仅合成 payload 和子进程调用已验证，未启用全局或项目 Hook。模型/服务不可用、原生能力无法验证、权限越界或数据安全风险才是阻塞；局部失败优先在原目标、预算内调整。严禁修改现有 WebCodex/WP 项目和现有原生工作会话，不通过 GUI 模拟完成通信。仅开发分支，不降低冻结的 V1 验收契约。

## 7. 自举协作检查点

开发约定见 [AGENTS.md](../../AGENTS.md)。本轮 Codex 在独立工作副本完成事件代码，Antigravity 对其代码及 Hook 隔离方案独立审查，网页总控通过 WebCodex 中继产物及审查意见、修正局部问题并独立验证。此为实机中继协作，不是 P3 的 MCP 直接消息总线。已准备专用 Antigravity Hook 测试目录、候选终止证据关联器及 scope 验证；未绑定到原生 App 专用项目，因此不宣称 Stop Hook 已真机通过。最新检查点见 [P2-04 自举协作报告](../research/P2-04-self-bootstrap-results.md)。


## 8. 原生客户端可见性、项目归属与长任务

用户已实际重启 Codex Desktop 并确认此前 WebCodex/App Server 创建的会话可见。该证据证明会话被原生客户端发现，不证明实时刷新或用户输入后后台同一会话接续已通过。此前独立 App Server 创建的测试线程有原生持久化记录及 SQLite 状态，但 project_id 为空、session_index.jsonl 未登记。不能将其直接解释为唯一故障根因。

本机 0.177.4 生成的 experimental schema 支持 project/create、project/read、thread/start(projectId)、thread/list(projectId) 与 thread/goal/set/get。普通初始化的项目创建未确认成功；先核对不存在同名测试项目，再明确 opt-in experimentalApi 并创建新专用项目及线程，重连后项目、线程归属与列表一致。Adapter 新增显式 native_project_id 与 experimental_api 配置，创建、读取、受控发送前和可信 attach 检查项目身份。项目检查不是原生原子写锁，仍存在外部重分配竞态；未直接改写原生数据库、未伪装客户端 originator。代码快照 1102917 的 44 项回归全部通过；真实项目归属及错误项目拒绝 PASS。新项目在 UI 中的实时可见性尚待实机确认。

原生 Goal 试验：在新专用项目会话中设置有界 P3 独立原型任务，tokenBudget=16000；Goal 自动启动执行并返回 budgetLimited；重连读取 tokensUsed=25160，turn interrupted，无代码产物。证明原生 Goal 是可以复用的持续执行候选，也证明该预算不能被当作严格硬上限，不能用它替代 P4 外部资源门禁。未自动增加原任务预算或重发。官方参考：https://developers.openai.com/cookbook/examples/codex/using_goals_in_codex 。

P2 仍需完成 Antigravity 可证明的终止事件及同会话受控续发、双端原生人工接管与实时同步验证、最终独立审查及 A01–A03 硬门禁。可并行开展 P3 独立原型，不能将其合并或宣称正式集成已完成。
