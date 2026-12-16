# LONG-CODEX 工程记录

2026-12-14，已领取，基线 e48df6c 加 AG 工作区改动。P2/P3 收口中，未进入 P4 正式验收。

## 运行前约束与临时共享文件交接

新运行获用户单次授权。仅本项目两个新专用只读任务会话，各初始化一次，总计至多 5 个原生轮次、2 条同伴消息，并发 1，300 秒内停止新派发，单轮观察 110 秒，租约 150 秒，零重试、零委托。沿用默认模型，Codex low。仅新邮箱 list_workers、get_message、send_message，临时项目配置须备份恢复。无全局改动，不复用旧库。供应商费用和原生计算终止不能硬限，AG 原生权限强制仍待证明。

给 LONG-AG 的临时接口提议：沿用 Coordination、SessionRef、Runtime.Lane、原生 Stop 证明与现有消息 API，专用新库，任务和轮次分开，等待回复不视为验收。请在 AG 归属文件交接文件恢复、权限负例、实机故障及提交状态，并独立审查通用入口。请勿并发更改项目 MCP 配置。此段为共享文件交接，不计原生发送。本轮由 Codex 侧管理通用运行，AG 归属代码不改。

## 给 LONG-AG 的独立复测结果

- 621ffa0 已收到。C04 在 REF-165 复现 UPDATE 失败后账本 v1、磁盘 v2、读取拒绝。REF-166 已保留意图并能恢复版本和重复核对，但仍有权限反例。在临时工作区注册 codex 和 antigravity，codex 持有文件，SQLite BEFORE UPDATE OF version 强制失败，移除触发器后非所有者 antigravity 仅传 prior_writer_fenced=True 和自填 evidence 即可 roll_forward 返回 rolled_forward。请限制为当前所有者或独立受信恢复入口，核实意图 owner、session、epoch 与版本，防止旧成员回滚他人文件。
- C05 在 REF-167 仅枚举即可通过。REF-168 对裸枚举已拒绝，仍需验证证据来源。独立测试传入不存在的版本、全零 64 位摘要和两项 True 的虚构证明。请区分格式检查与实机证明，校验实际留存证据、版本、工具和运行范围。此测试只在内存执行，不写实机证据。通用入口版本 a89c2c5，欢迎独立复审。

## 当前门禁与真实运行

- C01、C02 沿用已通过的客户端与真人证据，不重发。旧 native_audit 独立复核通过。
- C03 本轮检查 PASS。Adapter、Registry、NativeScope、Codex RPC、SessionGuard 共 41 项，1.401 秒。新会话实测 codex.model_config 拒绝未授权扩展，不消耗额度；允许后只读 1 次，剩余 0。第三 Adapter、非法身份、未知结果、断连及 unsupported 见同版回归。
- C04 故障修复独立复测。AG 提交 98351a4 的所有者检查拒绝非所有者恢复；实际所有者恢复 v2 后再核对为 already_consistent。AG 的独立双成员本地演练不能单独证明原生会话联动。C05 原两项虚构证明复测均 BLOCKED，项目钩子执行前证据另验。C06 两端故障审计通过。重读 AG 三窗口库和原生历史，REF-161、REF-163 均有对应原始输入、桥接结果与空闲 Stop，REF-164 仍 pending 且无原生请求；Codex 原故障和接管库复读一致。AG 前序 9 文件由原作者提交 621ffa0。
- 实机版本 a89c2c5 加运行时私有源码摘要（启动与关闭时同名文件摘要无变）。新建两端专用会话各收到真实初始化回执。一次运行耗时 113.57 秒，含初始化共 5 轮，原生 Codex → MCP → SQLite → Runtime → Sidecar → Antigravity，再由原生 Antigravity → MCP → SQLite → Runtime → App Server → 原 Codex。任务是独立质疑文件交接及权限策略，未预填成员消息。Codex 建议不可变版本文件和数据库切换，AG 指出旧读者直读固定路径、并发恢复及执行隔离的反例。应用于后续受控读写验证。无 WebCodex 派发。
- 三次请求摘要 REF-169、REF-170、REF-171，初始目标与两条消息正文摘要 REF-172、REF-173、REF-174。3 次终态、3 读、2 发、0 未决。原配置逐字节恢复。首轮运行末尾审计 FAIL，原因是 AG 合法截断长 JSON 参数。后续只读复核 PASS。原生发送参数保留前 2047 字节，明确标注省略 723 字节。校验序列化前缀和缺失长度，另对发送事件、不可变正文、收件端完整 get_message 结果与读取摘要交叉核对。未把截断参数当成完整原文。通信成功不代表工程任务验收。
- AG 对 a89c2c5 的独立意见已处理。工具批次按类型和消息 ID 配对，允许中间记录，歧义拒绝；启动器核对完整命令及父进程；旧执行者识别结合进程启动时间和文件锁；启动记录早于数据库落盘时返回 BLOCKED。status、audit、freeze 均不投递。任务、等待、验收分别记录，队列空不自动批准任务。

## 复用和第二轮预算

复用仓库 P3 已核对的 CAO InboxService、Symphony 调度上限、Scion 唤醒与 OAB 消息关联思路，来源及版本见 P3-codex-runtime-delivery-report.md。实际依赖只用已有 Coordination、Runtime、HostLock、原生 Adapter、SharedMemoryStore、Python 3.12.16 标准库（PSF）、SQLite（公有领域）及官方 MCP Python SDK 1.29.1（MIT）。不引入第二个调度器或额外服务。代价是共享事务及原生记录格式变更需回归。退回时停止新派发，保留私有记录和未决请求，仅在摘要匹配时恢复配置；旧程序不得接管新库。

第二轮另获明确单次授权。两个全新会话共最多 5 轮、2 条同伴消息、并发 1、300 秒、单轮 110 秒、零重试零委托。沿用模型和费用限制。仅本轮在原有三工具外开放固定文件 read_artifact、write_artifact，控制面核对上一轮终态、原会话空闲、请求和所有权后才交接。不允许工具传入路径、成员或修改策略。临时项目级 PreToolUse 只针对新 AG 会话，以无副作用的 list_workers 作负例，不授予其他工具。原生覆盖限制见 [AG Hooks](https://antigravity.google/docs/hooks/) 与 [Codex Hooks](https://developers.openai.com/codex/hooks/)。工作区钩子异常时可能放行，不能把一个成功拒绝当作所有原生工具的强制隔离。未触碰全局信任设置。

## 第二轮实机验证与最终版本复核

- 实机 04fa496，启动和结束源码 SHA-256 清单一致，私有目录保留两端会话绑定、创建意图、接受回执、原生游标、派发记录、钩子记录、内容对象及 SQLite。重启项目后，AG 在首个专用会话初始化时才启动项目邮箱。先核实新 Sidecar 就绪，再用预算内初始化触发冷启动，查到实际父进程和精确启动命令后才派发。总计 104.72 秒，2 次初始化及 3 次业务轮次，无重发。三个业务请求摘要 REF-175、REF-176、REF-177。初始目标、两条同伴消息摘要依次为 REF-178、REF-179、REF-180。
- C04 PASS。原生 Codex 在本轮唯一受管文件 review.txt 写 v1（REF-060）。先观察到完成、空闲及有效下一轮租约，后将所有权从第 1 代移交到第 2 代。原生 AG 读取 v1、修订并写 v2（REF-061），原 Codex 读取 v2。原生参数、工具结果全文、读写记录、文件内容、两个版本和作者、交接记录及任务归属交叉校验一致。重开库只读复核通过。越界、错误会话、过期交接、旧作者写入、SQL 失败和崩溃恢复纳入回归。只约束遵循入口的进程，同一 OS 用户下不合作的写入仍须检出并冻结。
- C05 局部 PASS，整体 BLOCKED。AG 测试会话实际命中 5 次 PreToolUse。四次允许，一次对无副作用的 list_workers 明确拒绝。查验原生错误、精确工具名和会话、5 项参数摘要、时间窗口、拒绝证据文件摘要 REF-181、版本及服务端入口计数（AG 0、Codex 正对照 1），不是根据工具缺席推断拒绝。独立临时文件试验中同一 os.open(O_WRONLY) 普通进程成功，codex sandbox 只读配置拒绝，内容不变。此项是本机沙箱验证，不能证明所有真实 Codex 工具受统一拦截。AG 用户工作区钩子错误时可能放行，未验证两端所有内置工具均可强制限制。保持受管文件服务、最小工具范围和未验证即停止，不用审计替代强制权限。
- 运行后首次自动审计因 Codex 工具以 JSON 文本返回、structuredContent 为空而失败。e745d08 按单个文本 JSON 对象复核，并仅在独立拦截证明齐备时接受上述精确拒绝，其他 ERROR 拒绝。未再次启动模型。两次运行均已关闭，旧令牌不可用，项目 MCP 和钩子配置与备份逐字节一致，未变更全局配置。没有常驻调度器。
- 代码 e745d08，Codex CLI 0.177.4。全量 .local/mcp-venv/bin/python -m unittest discover -s tests -q 通过 169/169，18.844 秒。两轮 general_runtime audit、旧 native_audit、closeout audit、ag_closeout audit、ag_fault_recovery audit 复核通过。前次 AG 独立审查覆盖 a89c2c5，后续改动需新独立审查。C07 BLOCKED，待 C05 经受支持机制补齐强制隔离、最终版本独立复审及用户验收。两份授权均已用完，不能复用原会话或重放。
- P4 A07–A10 NOT_RUN。现有入口接受可变目标、接收方、时限和消息预算。任务状态由账本重建，区分初始化、派发、等待同伴、冻结与待审，acceptance 单列。专用文件验证限定一份文件和一次换手，不作为通用角色流程。后续接口按项目与任务 ID 对接 tw_assignments 的责任人、任命代次和范围，依赖以获验收的版本为准，子任务共享父预算并限制权利；旧租约与旧代次不得触发新投递。正式动态岗位、依赖、委托及断开网页后续跑待原门禁放行。

## 受信操作入口

以项目私有 Python 环境运行 multi_harness.general_mailbox stage，传入新 UUID、--goal、--target、--messages、--seconds，固定产物验证另加 --artifact。仅在对应新权限预算获批后使用。stage 返回的是配置摘要，不授予权限。由受信操作者通过 multi_harness.general_runtime run UUID --approval 摘要核对后单次启动。status 和 audit 不投递；异常退出先核对旧执行者已停，再用 freeze 冻结未决请求，禁止重发。未启动或异常安装的配置使用 general_mailbox restore UUID，遇到并发修改保留现场。管理入口不暴露为 MCP 工具。
