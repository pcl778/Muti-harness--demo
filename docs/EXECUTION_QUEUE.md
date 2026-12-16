# V1 执行队列（已冻结）

**FROZEN — Development Discontinued / Research Prototype Archived**

无当前任务。A11、A12 本地交叉复审通过，A13、A14 和最终签署未执行。禁止按旧队列自动续跑。见[封版状态](../PROJECT_STATUS.md)和[证据账本](research/P5-evidence-ledger.md)。

以下是历史检查点，所有派发指令与授权均已失效。

## 2026-12-13 检查点

- P2：最新代码快照 1102917，Mac 44/44 PASS；Codex 已完成真实会话收发、受控管理、事件和恢复；用户确认重启后能在原生客户端看到会话。实验性原生 project/create、thread/start(projectId)、thread/list/read 已验证；新增项目身份校验。实时 UI 同步和人在同一线程直接输入后后台续接仍待验。
- Goal 原生试验：16,000 Token 目标预算，原生报告 tokensUsed=25,160、budgetLimited，turn interrupted，无产物；未再次派发或擅自放宽原目标预算。不能把原生软预算当硬门禁。
- P3 并行独立原型：p3/message-store-prototype，代码 062b12b，55/55 PASS（43 个 P2 基线测试、12 个 P3 测试，不与 P2 44 项相加）。经过真实 Antigravity 定向审查与修复，完成 SQLite 消息存储、项目内幂等、事务 claim、unknown 冻结、恢复、固定 worker 身份的狭窄工具入口。尚未接入实际 MCP/Harness。见该分支 docs/design/P3-message-store-prototype.md。
- 当前 Mac Runner Python 3.9.6；官方 MCP SDK 要求 >=3.10，mcp/uv 不在当前环境。先采用独立受支持运行环境，不修改系统 Python、不伪造 MCP 协议。

## 连续工作顺序

| 阶段/任务 | 状态 | 下一项具体动作 / 门禁 |
| --- | --- | --- |
| P2-06b/06c | 部分阻塞 | 通过受支持的专用 Antigravity 项目/自定义 agent profile 绑定隔离 Stop Hook；真实验证两轮续发、输入与 Stop 关联。禁止改动全局 Hook、现有桥或日常目录。 |
| P2-07 | 部分通过 | 在两端真实客户端中同一原生会话执行人工接管、续接和恢复管理；检查实时刷新与已运行 turn。 |
| P2-08/09 | 部分通过 | 最新版本完整独立审查、故障矩阵及 A01–A03 验收；通过才合并 main。 |
| P3-01 | 独立原型通过局部测试 | 以现有 SQLite/WorkerMailbox 作为候选；先做正式依赖选型和重新整合 P2 通过版本。 |
| P3-02 | 待执行 | 隔离 Python >=3.10 + 官方 MCP SDK；验证双端真实工具注册、身份绑定、原生请求 ID 和安全派发。 |
| P3-03/04 | 待执行 | 持久状态/共享记忆/事件游标，双端自主消息、重启恢复与 A04–A06。未满足 P2 门禁前只进行独立实验。 |
| P4 | 待执行 | 确定性任务图、岗位、并行/受控子任务与委托、持久预算及故障恢复；复用 native Goal 等扩展，但显式处理预算超限与证据。 |
| P5 | 待执行 | 程序测试硬门禁、独立 AI Reviewer、有限返工、真实端到端项目与 A11–A14。 |
 
派发长任务须一次提供完整目标、允许范围、验收、预算、阻塞条件及交接证据；成员自主分解工作并自行运行测试。总控应在真正阻塞或重大阶段边界检查，日常反馈进入项目记录。任务完成、失败、中断与预算终态均须核对，不以模型自述、日志打印或测试数量代替总验收。当前无已核实仍在执行的未决工作进程；检查点不等同后台运行承诺。


## 正式项目最新续接点

P2-06b/06c 原生两轮及 Stop 证据已实机通过；P2-07 两端管理接管通过但 UI 人工接管待验。P3-02 官方 MCP stdio 协议测试通过，原生权限/发现待解；派发账本与读取票据独立原型完成。下一步以 docs/research/P2-P3-project-native-mcp-checkpoint.md 为准。


## 2026-12-14 续接点

P3 固定结果交接自动实机往返已通过；自主 MCP 发信与原生权限仍未完成。优先使用成熟组件及官方接口，参考 Open Agent Bridge、Hardline、Agent Mail 的局部机制，禁止直接全局安装或改变审批。72/72 回归通过。见 docs/research/P3-reuse-first-agent-communication.md。


## P3 autonomous coordination continuation

Local coordination core and bounded autonomous native proposal probe passed; 88/88 regression. Next: reusable persistent service with process fencing and native-event recovery, durable ownership/takeover failure tests, supported per-session MCP discovery/approval, real native fault injection and A04-A06. Preserve P2 human takeover and final acceptance. Use member-led larger goals and independent evidence; do not hardcode a peer message sequence.


## 2026-12-14 双原生 MCP 接入验收

Codex 人工审批后实际写入；Antigravity 工作区服务器 schema 已加载，新正式项目会话 list_workers 与 send_message 实机通过，同一会话两轮终态匹配。隔离库两条精确 pending 记录，无全局配置或审批改动。下一步真实 MCP 自动唤醒、接收读取/回执、最小权限持续授权及常驻调度。详见 docs/research/P3-native-mcp-acceptance.md。

## 2026-12-14 P3 Runtime Integration 原型

- 双原生 MCP 发信基线不变。新增协调式 MCP 原子入队与持久任务绑定；新增单宿主锁/并行 lane/事件提示和补偿的有界 runtime 核心；101/101 回归通过。真实 SDK 往返用模拟 native 接收，真实原生整合及生产常驻未验。
- 已核对 CAO InboxService/EventBus 源码及 Apache 2.0 许可、Symphony/Scion/OAB 文档，保留既有 V1 路线，未安装整框架。
- 本轮原生双成员派发执行请求被安全检查拦截；无已确认运行的成员任务，未重试。总控完成独立代码和测试。后续任务见 docs/design/P3-runtime-integration.md；先完成真实 MCP 唤醒、接收回执和恢复，再按原门禁推进 P4/P5。

## 2026-12-14 P3 原生通信验收证据与 Runtime 整合

- 新增 coord_mailbox_events：服务端 send/read 与原任务、投递请求、原生会话及正文 SHA-256 同事务关联；重复操作幂等。协调式 MCP get_message 必须携带当前投递 token，仅能读取本轮入站消息；旧验收 mailbox 不改。
- 未知原生提交若已发生服务端读写，不能按未投递恢复或盲重放。服务端证据不能证明真实原生模型调用、客户端显示或模型收到响应，须独立核对客户端工具记录。
- Runtime + 官方 SDK 三次真实 stdio 客户端交互通过：总控只创建根任务，测试替身发信/读取、运行时自动投递及回复，未逐条人工中继。原生 Adapter 为模拟替身，不是实机模型。105/105 回归通过。
- WebCodex 本次新 Workflow Session 正常、项目基线可读写；已授权 Runner 插件目录为空，MCP gateway 无注册服务器。前次原生派发拦截未解决，本轮无新的真实原生任务派发。禁止绕过安全检查。下一步为受支持的原生派发、正式客户端双端工具调用证据与运行时整合验收；未通过不进入 P4 正式验收。

## 2026-12-14 P2/P3 Closeout 最新检查点

- 基线 b9d4f36：三轮双原生 MCP 自主通信已有真实终态、7 次工具调用和 5 条读写证据；用户已亲自核对两端客户端，V1-C01 可见性 PASS。
- 总控本轮只读 native_audit PASS；全量回归 125/125 PASS（17.889s）。保留既有单次授权实验及其证据，不复用已完成的运行账本派新任务。
- 收口验收矩阵、真人接管操作和两个成员任务卡见 docs/design/P2-P3-closeout-acceptance.md。真人接管、真实恢复、共享文件与记忆、原生权限边界、独立最终门禁仍待验；未产生 READY_TO_TAKEOVER，不要求用户立即操作客户端。
- P4 接口可做渐进准备，不改变 V1 工程契约或提前放行 A07–A10。
- 本轮新 CLOSE-CODEX / CLOSE-AG 原生任务派发请求再次被平台安全检查拒绝；只读复核确认派发 journal 不存在、工作区干净，未获原生任务接受证据。MCP Gateway 和 Runner 插件目录为空。未绕过或重复提交；成员任务卡保留，等待合规的原生入口/用户从客户端启动。此阻塞不改变 V1-C01 PASS。

## 2026-12-14 契约 1.1 最新收口（覆盖旧检查点，不回写历史）
- 用户批准 ADR-009；不要求第三方全内置工具隔离，仍强制受管资源权限、原生权限适配及任务准入。
- ff3dc42 的成员报告：C01–C04/C06 PASS（C04 真实双端文件交接、C06 双端控制进程退出三窗口）；总控重新运行完整回归 169/169 PASS，20.073s，退出 0。此前真人与原生通信证据保留。两轮实机授权均已用完，临时配置恢复；本轮未重放。
- C05 尚需新版验收：受管入口负例、两端原生能力/权限适配、任务提交与派发前的硬限制准入、审计冻结；特别是 general_mailbox.policy/validate 仍为固定实验策略，team_workspace 权限计算尚未贯通通用调度准入。不能直接将旧 require_enforced_isolation 置 false 作为放行。
- C07 BLOCKED：完成新版 C05、版本绑定的最终独立复审及证据汇总后，A01–A06 收口。P4 A07–A10 尚未正式运行；已有 general_runtime、team_workspace 基础，优先贯通真实多岗位、多任务、预算继承及网页断开后运行。
- 下一阶段任务以 docs/design/P4-team-orchestration-next.md 为准。未新增实机权限或预算，未派发模型长任务。

## 下一批执行任务（用户已批准目标）
- NEXT-CODEX / NEXT-AG：docs/design/P3-P4-next-execution.md；C05a–d 与 C07 交叉独立复审，正式收口后衔接 P4 A07–A10。两成员文件所有权分离。
- PENDING_CLAIM：WebCodex 本轮原生派发插件与 MCP Gateway 仍无可用入口，未获得原生任务接受回执；不重试此前被拒绝的派发机制。旧实验授权已用完，新实机预算不得继承。

## 2026-12-14 最新资源分工（用户指定，基线 87e5370）
- 最新 mh_team 双向原生通信通过（139.38 秒、5 轮、2 同伴消息、零未决）；Codex 已补验 HIGH-1、C05a–d 与历史证据，成员报告 205/205 PASS；P4 TeamHost 有本地前置实现，A07–A10 尚未实机验收。C05/C07 等待最终版本独立复审与总控合账。WebCodex 项目读取已正常，两个诊断接口不可用并非 C07 必需条件。
- 当前资源优先级：Antigravity 为主力开发与推进负责人，Codex 为低额度副手（用户报告 AG 额度充足、Codex 较少）。这是可动态调整的项目任务分工，不改变原生权限、验收、预算上限或 Harness 能力声明，不固定岗位与 Harness 类型。
- 第一项任务：NEXT-AG 独立复核 87e5370 对 1b34168 后的补验及相关程序，重点核验 2c87313、C05a–d、历史版本证据、50 次并发发送、失败默认拒绝；独立重跑关键测试并给出明确放行或反例。审查阶段保持只读、不得直接修复被审查产物；如需返工，由原作者或另行分配执行者处理。总控复核证据与全量回归后合账 C07。
- C07 通过后：AG 主持 P4.1–P4.4 通用运行入口、动态任命与交接、依赖/并行/委托与资源预算、脱离网页后的本地运行整合。Codex 优先承担独立审查、其既有核心模块的关键修复与必要接口协商，避免重复研究/全量重复实现。仍遵守文件所有权与执行者/审查者分离；必要时通过独立工作树/有证据的交接转移归属。
- 资源调度作为 P4/A09 的现有需求细化：受信操作者可更新成员可用性、人工报告额度状态与优先级，调度器按任务能力/权限硬门槛、依赖、会话占用、已批准预算和人工优先级决定新任务；调整不覆盖正在执行的租约，不扩大授权。供应商额度不可观测时记录 unknown/人工提供及更新时间，不虚构精确配额或自动读取能力。V1 人类可调整，V2 智能建议不属于 V1 交付门槛。
- 本次仅记录资源策略和下一步，不启动新的原生任务，不复用已关闭运行窗口。旧分工为历史安排，当前以此节为准。

## 当前执行批次（用户批准工程目标）
- AG-LEAD / CODEX-SUPPORT 已分配，具体任务见 docs/design/P3-P4-next-execution.md 末节。AG 先独立复审 87e5370 补验，C07 合账后主导 P4；Codex 低额度副手做关键修复与独立审查。资源感知调度纳入 A09。
- PENDING_CLAIM：本轮 WebCodex 项目连接正常，Runner 插件 0、MCP gateway 0；无可用直接派发接口，未获新原生接受回执。旧窗口已关闭；不重用旧授权。

## 2026-12-14 P4 正式执行批次（C07 已签署）
- C07 PASS，A01–A06 收口，见 docs/research/P2-P3-C07-controller-signoff.md。P4 实机验收以 docs/design/P4-native-team-acceptance.md 为准。
- Codex 副手先针对 4845d0e 三项返工独立复验；AG 主力并行准备真实 P4 接线、受信运行与审计入口，复验通过后再启动明确授权的新窗口。A07–A10 实机 NOT_RUN；不拿旧 team_review 或 MockAdapter 冒充。当前未获新原生任务接受回执。

## 2026-12-15 W1 总控核验与 W2 决定（最新）
- ac64005 / W1 REF-001：整轮 BLOCKED；总控独立核对三轮实际工具调用、17962.0ms 原生并行、账本及授权关闭，原历史审计 PASS。详见 docs/research/P4-W1-controller-review-and-W2-decision.md。
- 批准 AG 主力按报告 8.5 节做最小代码修复和本地回归；Codex 副手独立复核 W1 与修复版本。新 W2a/W2b 实机计划、摘要、工具权限与预算仍待独立授权。A07–A10 部分实机证据有效，整项未通过；不扩大功能范围、不重放 W1。

## 2026-12-15 · Multi-Harness Workbench 产品定义与 P4 当前收口任务

- 用户确认 `Multi-Harness Workbench` 为最高层产品定义，已建立 `docs/PRODUCT_VISION.md`；V1 工程契约和 ADR 保持原样、继续作为技术/验收权威。
- 当前产品路线固定为：P4 A07–A10 → P5 A11–A14 → A01–A14 全部 PASS 后 V1 正式完成 → 再建设 V2 Intelligent Supervisor。
- P4 最新真实证据由 `docs/research/P4-controller-evidence-ledger.md` 统一记录：W2a 并行、W2a-ctrl rebalance/pause-resume/stop、W2b 有界委托、W2b-2 版本绑定产物与独立审查均有原生 audit PASS 子项；A07–A10 整体仍未全部 PASS。
- 当前全量回归 254/254 PASS，`multi_harness.native_audit` PASS。P4 尚缺 A07 旧 epoch 拒派、A08 fallback/substitution、A09 超消息/超委托/超并发请求零副作用负例、A10 上层控制连接断开后的本地继续运行证据。
- 当前任务书：`docs/design/P4-P5-execution-plan.md`；AG 主力任务 `docs/design/P4-W2C-AG-LEAD.md`；Codex 只读独立复审 `docs/design/P4-W2C-CODEX-SUPPORT.md`；P5 后续任务 `docs/design/P5-A11-A14-execution.md`。
- WebCodex Runner 本轮 Plugin 列表为 0、MCP Server 列表为 0，故本轮没有从 WebCodex 直接向原生 Codex/Antigravity 发送新任务或获得 ACCEPTED 回执。上述任务书已写入项目，需由原生客户端领取；不得把任务书写入描述成原生派发成功。
- 新真实运行仍需新 request、源码/配置/loader 摘要和逐窗口操作者审批；旧 W1/W2 授权不继承、不重放。AG 主力、Codex 副手是当前资源优先级，不是永久角色绑定。
