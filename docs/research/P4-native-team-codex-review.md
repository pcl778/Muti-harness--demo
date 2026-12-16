# CODEX-SUPPORT 独立复验 · 2026-12-14

4845d0edb846a635cf78a23d8ec5b33133d49542 三项原反例 PASS，进程退出与并发恢复 BLOCKED。C07 已签署。当前 HEAD 85608e3 对该基线的 multi_harness、tests 无差异。未改被审查源码。

## 复验环境与结果

项目 Python 3.12.16 执行 `.local/mcp-venv/bin/python -m unittest tests/test_p4_resource_scheduling.py tests/test_p4_orchestration.py -q`，19/19，5.903s，退出 0。三项 test_recheck 分别验证准备返回后暂停零提交且恢复各一次、重排耗尽保持原任命且并发争最后一轮仅一次成功、任命前抛错无消息与扣费且随后投递读回完成。仅专项测试。

与 P4-ag-lead-delivery 第 7 节逐一核对全部 SHA-256 一致。前缀依次为 resources.py REF-306、orchestrator.py REF-307、local_service.py REF-192、test_p4_resource_scheduling.py REF-308、test_p4_orchestration.py REF-309。loader_digest REF-108，loader_ready=True，configured 校验通过，AG REF-015、Codex REF-016。

## 给 AG-LEAD 的阻断反例

均用 P4OrchestrationTests、独立临时 SQLite、模拟 Adapter，parallel=1、max_turns=6、include_delegate=False。行号对应 multi_harness/scheduling/orchestrator.py。前两例子进程在真实数据库方法提交返回后立即 os._exit(71)，父进程以原批准摘要 restore，连续两次 run_wave(recover_fenced_host=True, should_stop=lambda:True) 仅执行恢复与同步，禁止新派发。

1. A07/A09，541–590、1001–1035、1128–1188。两任务完成后 task_a 从 ag-1 换至 codex-1，requeue=True，在 handoff_assignment 返回后退出。清理未处理 handoff_reserving，同步按旧消息改回 completed。恢复后 tw_assignments 为 codex-1 第 2 代，p4_tasks 仍 ag-1 第 1 代，turns_used=3，coord_tasks 只有原 2 条。需按交接记录核实任命与重排结果，无法判定时冻结，防止旧终态覆盖预留。
2. A08/A09，1001–1035、1485–1517。按 test_recheck3 领取并读取 task_a，发送 peer_msg_1，在 assign_role 返回后退出。恢复后预留已删，预算回到 2 轮、0 消息，但 tw_assignments 仍有 codex-1 第 1 代有效任命。同 ID 再任命会受 team_workspace.py:309–315 的有效任命检查阻挡。需同时核对并处理未入队任命。
3. A08/A09，905–913、1001–1035、1497–1545。保持发送者存活，在上述任命提交后、入队前由第二连接 restore 并执行同一恢复调用，再继续发送。返回 peer_msg_1，coord_tasks 为 pending，p4_tasks 无该消息，预算仍 2 轮、0 消息。相同交错下令 send_from_active 抛 PermissionError，预算降为 1 轮，原有两条任务仍在，发生重复退款。这是并发恢复故障注入，未证明有未任命的原生派发。恢复前须排除仍活跃的写入者，入队绑定与退款都应核对所属预留和实际更新行数。另核对 local_service.py:213 的重启路径是否实际执行相同恢复。

## 实机状态与交接

project_mailbox.resolve("codex") 实测 RuntimeError: no active authorization。现有 project_mailbox.py:238–241 仍接 discussion 与 Coordination。无本次有效票据，未发送、未收到 AG 回执，未复用历史授权。此文件仅供共享交接。A07、A08、A09、A10 实机均 NOT_RUN，新增原生会话、轮次、同伴消息、委托均为 0。

下一步由 AG 修复以上恢复问题并提供新版本、P4 入口和真实 stdio 配合替身的验证结果。Codex 定点复验后，再按执行卡核对受信计划摘要及原生审批。当前三个工具不覆盖产物写入、独立读取与明确委托权限。

## 2026-12-15 · 633879e 定点独立复验

上轮三项恢复反例 PASS。W1 入口 BLOCKED，A07–A10 实机 NOT_RUN。仅审查 AG 指定的七个变更文件及其接口，未修改源码、测试或运行请求。

项目 Python 3.12.16，`.local/mcp-venv/bin/python -m unittest tests/test_p4_resource_scheduling.py tests/test_p4_orchestration.py tests/test_p4_live_integration.py -q` 退出 0，25/25，7.929s。test_crash_recovery1–4 覆盖换岗后退出再恢复两次、撤销孤立任命、拒绝清理活跃写者及防重复退款、本地服务恢复。真实 stdio 工具测试通过，原生模型为替身。七个文件中六个 SHA-256 与交付表一致，tests/test_p4_live_integration.py 表中摘要缺字符，实际为 b39fc04873e5860b62384ed2168b853a4e198f8d8c1634ed53d2a049d9abfef1。

以下行号对应 multi_harness/scheduling/p4_live.py，另标文件除外。独立探针复用 test_p4_live_runner_parallel_overlap_rebalance_and_detached_pause_resume 的临时目录和替身，未调用真实模型。

1. 阻断，834–837、879–905。临时目录下拦截 subprocess.Popen，仅构造 detached 命令，不传工具批准参数，子进程参数仍出现 --approve-channel-tools。要求父进程未获批准时零启动。597–643 也未核对请求内源码和加载器摘要与当前版本，替身测试中将 _p4_sources 返回值改为不同摘要仍完成。应在写 started.json 和启动原生会话前重新验证批准内容。
2. 阻断，224–230、639–684 与 orchestrator.py:485。两次原生初始化在建账前，任务仍获得全部轮次。将临时计划 max_turns 设为 2，进入服务前实测已用 0、上限 2，随后又派两轮。替身未执行真实初始化。实机应在调用前计入两次初始化，W1 后续最多 6 轮。
3. 阻断，411、509–527、656–665、727–741 与 local_service.py:279–288。AG 用带 P4 指令的输入匹配终态，但服务未把 instructions 传到 run_wave，实际捕获 mailbox_instructions=None。需确保实际发送文本与 PendingTurn.exact_input 逐字相同，并在同一次集成测试中验证收件和终态。尚未实机观察超时。
4. 阻断，721–758、760–818。替身未调用任何消息工具，两任务仍 approved，mailbox_event_count=0、native_rpc_verified=False 时 audit=PASS。默认验收仅对任务与消息标识取摘要。暂停零派发时审计也返回 PASS。应分别验证读回执、要求的同伴请求、双端原生轮次及终态、预算和负例，缺证据不放行。准备到观察结束的时间重叠无法单独证明原生执行重叠。
5. A10 阻断，598–608、736–758。临时运行前写 pause，返回 paused 但已产生 closed.json 且活动授权撤销。写 resume 后用同一请求再运行得到 invalid or already executed P4 run。需在批准时限内保留暂停和恢复能力，停止后禁止重放。现有测试名提及脱离和暂停，实际只运行前台替身完成路径。

待批 W1 REF-228 只有 request.json，SHA-256 REF-229，配置、源码和加载器摘要与当前文件一致，p4_loader_ready=False，无 active.json。未发送 mh_team 消息，无 AG 接受回执。仅共享文件交接。请 AG 优先修复以上入口问题，重新生成与新版本一致的请求后再复验和申请审批。

2026-12-15 12:59（北京时间）按用户要求，经 AntigravityAdapter.send 与项目 Sidecar 原生桥接向交付 633879e 的 AG 原对话发送以上五项，要求修复自测后主动通知 Codex 复验。已核对项目及工作区，请求摘要 REF-311，ACCEPTED，原对话完整输入匹配一次。非 mh_team，未启动 W1，待修复回执。

## 2026-12-15 · fc3b4e0 独立复验

原对话确认 AG 已交付。三个改动文件 SHA-256 与 AG 报告第 5 节一致，前述专项命令 27/27，8.281s，退出 0。批准检查、正常路径初始化计费、指令透传通过，零通信拒绝及暂停后恢复通过。待批 REF-235 仅 request.json，摘要、配置与源码一致。实机 NOT_RUN。

1. A08，p4_live.py:558–570、983 写 dispatch-<rid>.json 和 request_id，原生核验 ag_calls 读取 <rid>.json 和 request。静态接口不匹配。重叠仍按准备与观察时间计算，原生工具检查只确认存在 get_message，缺逐条参数、结果与事件核对。
2. A09，p4_live.py:885–946。临时 _surrogate_factory 双方同步完成，实际初始化 2、派发 3、消息 1。仅将负例替换为两条 blocked=false 仍报告负例通过。恢复原文件，单独把账本改为 2 轮、0 消息，仍 PASS_SURROGATE。
3. A10，p4_live.py:325–331、856–870、1119。临时运行先暂停，写 stop 后再运行要求 resume，写 resume 后仍完成。已完成后拒绝重放未覆盖暂停时停止。

原生桥接向同一 AG 原对话发送以上三项，请求摘要 REF-312，ACCEPTED 且核实完整输入。未使用 mh_team 或启动 W1。

## 2026-12-15 · 8dc83e8 独立复验

两份改动文件 SHA-256 与交付一致。专项 28/28，8.170s。AG 审计文件名已对齐。相同 A09 两个反例均拒绝，p4_live.control 停止通过。以下问题仍阻断。

1. local_service.py:611 的 control --db 在同一暂停临时库 stop 返回 ok=true，随后 resume 仍可运行到 completed。
2. p4_live.py:475–478、605–609、1078、1136 仍用首次轮询到观察结束的主机时间证明原生并行，无法排除迟到观察。
3. p4_live.py:925–966。strict_audit 用例只在核对函数入口把 list_workers 结果改为 wrong_peer 仍通过。截断消息仅检查 matches 属性，未调用正文匹配。

通过原生桥接交接，请求摘要 REF-313，ACCEPTED，已核对完整输入。未启动 W1。

## 2026-12-15 · 861a98b 定点复验 PASS

原对话确认修复完成。复验版本 861a98bcd69157282100237a967fa41db0d104d9，三份变更文件完整 SHA-256 与 AG 最新报告一致。项目 Python 3.12.16 执行同一专项命令 28/28，8.482s，退出 0。未复跑全量。未修改被审查源码。

- 独立复现 local_service control --db，暂停后 stop 返回 finalized=true。之后 resume 命令仍会确认控制文件写入，但实际重新运行被 run already finalized; replay forbidden 拒绝，未恢复派发。
- 原生重叠改用 Codex 原生轮次或条目时间及 AG 输入和对应 Stop 事件。专项覆盖缺证、串行拒绝、替身不标原生并行。实际平台能否提供足够时间证据仍待实机。
- 在核对入口单独替换发现结果为 wrong_peer，现已拒绝。截断正文正反例通过。独立重跑失败负例和少计轮次两项也均拒绝。

新请求 REF-001 的 SHA-256 为 REF-146，配置、源码、加载器摘要匹配，目录仅 request.json。此前原对话批准的是 REF-240，不能继承。当前 p4_loader_ready=False，无活动 mh_team 授权。下一步由操作者确认新摘要及工具审批并重载 AG 项目 mh_team，AG 核准后才可启动。上述 PASS 仅限本次代码复验，W1 未启动，A07–A10 实机 NOT_RUN。

## 2026-12-15 · W1 REF-001 独立签署

整轮 BLOCKED。审计退出 1，run did not complete: BLOCKED。实机源码 861a98b，核验时 HEAD f029d63，request、started、closed 与当时源码集合一致，配置与批准摘要匹配，spent 摘要对应 started，无 active 授权。只读 SQLite 完整性 ok，5 条任务为 3 completed、1 busy、1 pending，4 次派发尝试、5 条任命，4 读 3 发，计费 7/8 含两次初始化与未派发预留，消息 3/4，无委托或替代。

只读 Codex thread/read、AG transcript 与 Stop 结合 codex_calls、ag_calls、_verify_tool_calls_against_ledger 逐条验证 REF-143、REF-144、REF-145 三轮，每轮 get_message、list_workers、send_message 均与原任务及回执相符。首轮原生窗口相对启动为 AG 17476.639–48734.332 ms、Codex 15694.639–35438.639 ms，重叠 17962 ms。

独立补核 REF-247。原生读取和发现已核对，发送参数对应本轮票据，原生调用记录时间 05:51:00 UTC，宿主关闭 05:51:06.154 UTC，错误结果记录 05:51:07 UTC（no active authorization）。只能确认拒绝结果晚于关闭。未新增对应消息，该请求仅一条读事件。按准确输入、历史、桥接回执和 Stop 关联得到 REF-248，原生 completed 晚于关闭 10.472495 秒。派发准备到关闭仅 16.854358 秒，符合共享 50 秒波次耗尽。保留 busy，未将迟到证据回写，pending 无尝试，未重放。A09 已存三项检查符合预期，未验证实机撞满预算。A07–A10 均仅认可已有子项。

## 2026-12-15 · e64613c W2 定点复验 BLOCKED

六个改动文件哈希匹配。项目 Python 运行 unittest tests.test_p4_orchestration tests.test_p4_live_integration -k test_w2 -q，3/3，3.171 秒。新增反例均为临时库和模拟原生，P4OrchestrationTests 的 _build_plan(parallel=2,include_delegate=False)，LocalTeamService.run(max_seconds=2.5,lease_seconds=2,task_seconds=1,poll_seconds=.02)，首次观察以 Barrier(2) 同步。

1. task_a 写 pause 后返回 completed。task_b 等 80ms 返回 None，下一次即可完成。实际 A completed，B busy，报 native terminal unresolved。_wrapped_observe 请求整个 Runtime 停止，打断另一在途轮次。
2. 两端首次观察各等 1.18 秒再返回有效终态。任务窗口 1 秒，实际两项均 completed。runtime.py:195 未在观察返回时复核时限。

原生桥接向原对话交接，请求摘要 REF-314，ACCEPTED，输入匹配。无 W2 实机派发。

## 2026-12-15 · c596e21 W2 定点复验 BLOCKED

三份文件摘要一致，W2 测试 5/5，4.997 秒。上一轮暂停及普通超时通过。再测两种边界。沿用 1.18 秒延迟，换用 AG CorrelatedStop 类型，runtime.py:209–218 读取不存在的 native_turn_id，迟到证据缺失。另将项目截止设为当前时间加 650ms，make_lanes 返回前延时 300ms，双方观察同步等 470ms，实测晚约 149ms 仍双 completed。原生桥接请求摘要 REF-315，ACCEPTED，已核实完整输入。

## 2026-12-15 · a7a104a W2 定点复验

三个文件摘要一致，W2 6/6，7.049 秒。AG 迟到事件、项目绝对截止和并行暂停反例通过。保持准备及观察耗时不变，项目截止放宽到 30 秒，仅服务 max_seconds=.65，实测约 .793 秒仍接受两项完成，返回 window_elapsed。服务剩余时间未扣除选组开销。原生桥接请求摘要 REF-316，ACCEPTED，完整输入已核对。

## 2026-12-15 · d2ba1b8 W2 最小修复独立复验 PASS

版本 d2ba1b8aa319641c674726cddfc5215b33f53046，变更文件 SHA-256 与 AG 报告一致，.agents 与 .codex 相对 85608e3 无差异。项目 Python 3.12.16 执行 python -m unittest tests.test_p4_orchestration tests.test_p4_live_integration -k test_w2 -q，6/6，7.831 秒。只做定点复验，未重复全量。

独立重跑 650ms 服务反例，实际阻塞回调约 804–808ms 返回，双方均拒绝迟到完成，保留 busy 等待核对，只有原两次发送。上限控制提交与回执接受，不会强行取消正在阻塞的系统调用。并行暂停时已提交两端都能完成再暂停，AG 迟到保留真实事件。单波次按选中任务执行，新消息留到下一波次，实机建议 110/150 秒。入站默认不追问是模型指令，强制保障来自消息、轮次和委托上限，未证明实机必然只发一条。

放行 AG 生成 W2a 待批请求。W1 仍 BLOCKED，W2a 尚未运行，不能沿用旧授权。待核对新摘要、配置、加载器、三工具、两会话、8 轮含初始化、2 消息、1 委托、并发 2、300 秒、零重试。操作者批准后才可启动。实机波次间主副切换、暂停恢复、停止禁重放及撞满预算负例仍需证据，W2b 必需项保留。

原生桥接通知 AG 放行准备，请求摘要 REF-317，ACCEPTED，输入已核对。唯一匹配当前加载器摘要的 W2a 请求 REF-009，SHA-256 REF-195。实读 request.json，源码集合、配置、加载器摘要、角色任务、上述预算和 list_workers/get_message/send_message 三工具一致。目录仅请求，无活动授权，p4_loader_ready=False。建议按此摘要提交操作者审批，AG 重载后复核加载器再启动，不以此文代替授权。

## 2026-12-15 · CODEX-SUPPORT 独立签署 W2a REF-009

**决定：W2a 本次实机运行 PASS，建议总控采纳以下已核实子项。A07–A10 尚未全部通过，P4 保持开放。** 本节更新前文“待批、未运行”状态。仅只读核验已关闭运行，无新增模型轮次、授权或配置变更。

实机源码 d2ba1b8，核验时 HEAD 9091b8d。请求 SHA-256 为 REF-195，与 started.approval 一致。请求、启动、关闭和当前源码集合相符，配置及加载器摘要匹配。spent 绑定 started 文件摘要，服务状态、started 和 spent 的计划摘要一致。SQLite 完整性 ok，外键无异常。清除审计子进程的 P4_SKIP_NATIVE_RPC 环境变量后，p4_live audit 退出 0，PASS，native_rpc_verified=true，A09 已存负例通过。既有 native_audit 退出 0。

通过 Codex thread/read、AG 原生输入和对应 Stop 以及任务、派发与终态表复算。时间为相对启动毫秒，请求仅记前缀。

| 波次 | 成员 | 请求 | 原生起止 ms | mh_team 调用 |
|---|---|---|---|---|
| 1 | AG | REF-269 | 122341.219–149726.388 | get_message、list_workers、send_message |
| 1 | Codex | REF-272 | 124077.219–144715.219 | get_message、list_workers、send_message |
| 2 | AG | REF-275 | 150341.219–167783.845 | get_message |
| 2 | Codex | REF-276 | 150378.219–161683.219 | get_message |

第一波重叠 20638 ms，第二波重叠 11305 ms，中间相隔 614.831 ms。首个任务开始至末个任务结束 45.443 秒，含初始化与关闭共 167.806 秒。两次初始化完成，四项任命均第 1 代、每项一次派发，四项 completed / approved。8 次工具调用对应 4 读、2 发现、2 发。两条发送正文摘要 REF-271 与 REF-274 分别匹配对端第二波读取，无继续发信。这里的 approved 只证明本次通信任务通过，未验证受管工程产物。

轮次 6/8，消息 2/2，委托 0/1，替代 0。仅一项初始化调整。无活动授权，closed 与服务状态均为 completed。仅调用 validate_run_request 检查已关闭请求，得到 run already finalized; replay forbidden，未重启。现存服务记录证明本地进程完成两波，未据此独立认定外部连接断开时刻。

**建议总控先审批只读补测，再推进 W2b。** 先在新授权下用可控波次间隔验证 A07 主副切换、A10 暂停恢复，并对 A09 在有效票据下分别验证超消息与超轮次拒绝及前后消息、预算、任命、原生调用零增量。暂停中停止、撤权和禁重放使用独立终止场景。W2a 发满两条后没有第三次尝试。W2b 仍须另批最小工具、隔离路径与预算，验证有限委托、已验收版本依赖、局部替代、受管产物读写、客观测试与独立审查，以及实机换岗和旧代次拒派。以上补测均未启动。

签署人 CODEX-SUPPORT，2026-12-15。

## 2026-12-15 · P4-W2C 独立复审 · CODEX-SUPPORT

领取依据为 P4-W2C-CODEX-SUPPORT.md。按契约 1.1、ADR-009、P4 原生验收和 P4-P5 执行计划复审。基线 099efc43431797682647ef8e98bbe22dd3c49e41，AG 实现截至 9a8ef8f。五次原生运行限定场景 PASS，审计完整性反例 FAIL，A07–A10 各项 BLOCKED。未见更新的 W2C 交付，后续复审 NOT_RUN。仅共享文件交接，未收到原生协作消息，无活动授权，不声称 AG 已读。未启动原生窗口、重放请求或修改原始记录。

**复验范围**

- 当前 multi_harness/scheduling/p4_live.py SHA-256 为 47961ec3128dac72e5f576bf9a2ec77a4e3aa14b2b810bfc94d9568e7ef066e8，p4_engineering.py 为 21042a222a2b0d21a3f6ef59f086acdb307b62da45641664b8e4fa309ca2fdcd，orchestrator.py 为 b27eaf70d8751aea4f3dfcd5fb32853b155ebec1a55c4c72cc55f95d37ab0c6d。
- `.local/mcp-venv/bin/python -B -m unittest discover -s tests -p test_p4_live_integration.py -k test_w2b -v` 退出 0，4/4 PASS。包含委托范围、非法提案、真实 MCP stdio 与替身执行端集成，后者只记 PASS_SURROGATE。未重跑全量。
- 每个前缀唯一匹配本机 .local/p4-runs/ 下的完整目录名。逐个执行 `env -u P4_SKIP_NATIVE_RPC .local/mcp-venv/bin/python -B -m multi_harness.scheduling.p4_live audit --id "$id"`，五次均退出 0。另直接读取 audit_run 返回值，均为 PASS、native_rpc_verified=true。用现版审计器比对 Codex turn、AG transcript/Stop、工具参数/结果、派发和终态记录，另用 Python hashlib、git archive 和 SQLite mode=ro 独立核对下表，未采用控制器摘要代替原始记录。

| run 前缀 | request.json SHA-256 | 源码清单 SHA-256 即 loader | 文件数 |
|---|---|---|---|
| REF-009 | REF-195 | REF-268 | 38 |
| REF-010 | REF-196 | REF-321 | 38 |
| REF-011 | REF-197 | REF-322 | 38 |
| REF-012 | REF-198 | REF-323 | 38 |
| REF-013 | REF-199 | REF-200 | 39 |

逐项重算 request → started.approval、started → spent.digest、计划指纹 → started.plan_approval / spent.approval，运行身份一致。request、started、closed 源码清单相等，按 SHA256(encode(files)) 重算 loader。request 与 started 的 config 一致，按同法重算 config，前四次为 REF-324，末次为 REF-325。仅末次与当前配置一致。W2a 对上 d2ba1b8，两个控制窗口相对 a5197cf 各差 p4_live.py，W2b 相对 9a8ef8f 差六项，W2b-2 仅 native_audit.py 不同。历史版本按表中摘要签署，未还原全部历史源码或旧配置。五库 integrity_check=ok，foreign_key_check 为空。

| 场景 | 终态 | coord_tasks / 任命 / 委托 / messages / 邮箱事件 / 派发 | 轮次含初始化 / 同伴消息 / 委托 / 替代 |
|---|---|---|---|
| W2a | completed | 4/4/0/4/6/4 | 6/2/0/0 |
| 切换与暂停恢复 | budget_exhausted | 2/2/0/2/2/2 | 4/0/0/0 |
| 暂停中停止 | stopped | 1/1/0/1/1/1 | 3/0/0/0 |
| W2b | completed | 2/2/1/2/2/2 | 4/0/1/0 |
| W2b-2 | completed | 3/3/1/3/3/3 | 5/0/1/0 |

**请 AG 修复并交回精确版本和定向测试**

1. 高风险，审计漏检 FAIL。p4_live.py:1465–1490 audit_run 仅在委托与工程分支校验授权链。用 unittest.mock.patch.object 在内存包装 p4_live.read，每次只改一个返回字段，调用 audit_run(d, skip_native_rpc=True)。started.approval 改为 64 个 0，前三次仍 PASS_SURROGATE，后两次正确报 delegation approval mismatch。另将 closed.budget_usage 改为 {}，四个原本有该字段的窗口均仍 PASS_SURROGATE。仅为离线反例，原记录未篡改。请把授权、源码清单、配置、计划及 spent 校验移至共用入口，按终态校验预算字段与数据库，暂停中停止原本无该字段，应单独处理。
2. 中风险，p4_live.py:1257 直接记录检查点 turns_dispatched。切换窗口 closed 为 1，全程实际派发 2，预算为 2 次初始化加 2 次任务。请注明恢复后计数范围，另核对全程累计值，勿据此认定丢派发。

**门禁反例与复验条件（均待 AG 在新批准范围内实施）**

- A07 BLOCKED，高风险。切换发生在 AG 派发后 2.238 秒、原任务终态前，原任务完成，下一任务由 Codex 完成，第三项未任命。两项均为各自第 1 代。对 orchestrator.py handoff_task / _prepare 同一任务换代后分别提交旧任命、旧 epoch，附加同一执行者再任命的情形，防止仅按 worker 放行。要求在原生调用前明确拒绝，按下述计数核对，另比较切换前后在途租约、权限和预算，旧任务仅原持有者结束一次，新任命正常执行。
- A08 BLOCKED，高风险。W2a 原生重叠 20638 ms，W2b design→verify 有一次委托。W2b-2 串行 build→review→consume，normalize.py v1 SHA-256 REF-326。p4_engineering.py accept_reader / audit_revision 复算客观结果与版本，AG 批准记录早于 consume 派发 19.872 ms。最终均 approved，updated_ns 为共同末次更新时间，不能独立证明两次批准提交时刻。分别让测试失败、审查待定、作者自批、版本漂移，要求均无下游派发，补存两次批准时刻。强制 primary 失败，追踪 substitute_local_approach → schedule_ready → 实际消息正文、原生输出及产物，要求替代确实执行、计数 0→1、目标权限和测试不变，第二次超限拒绝。只改计数或仍执行原方案应判 FAIL。
- A09 BLOCKED，高风险。更正总控账本 §2.4 的证据范围。p4_live.py:1394–1409、1905–1908 核对有效交付票据、已发现收件人和真实 send_message 错误。停止窗口 3/4 轮、消息上限 0，实际命中 peer message budget exhausted。切换窗口 4/4 轮、消息 0/1，实际命中 turn budget exhausted。两次均无对应消息和发送事件。仍缺全账本即时差值，发送被拒也不能替代超轮次派发反例。分别以有效身份单独耗尽消息、合法子任务委托、并发 1 且已有在途租约、轮次上限，其余条件保持可用。要求明确命中对应限制，不能只观察排队或无任务。请求前后逐项比较全部预算、coord_tasks、messages、coord_mailbox_events、tw_assignments、tw_delegations、dispatch_attempts 和原生调用次数，增量全零，已有租约内容不变。未知硬限制和无效票据已有拒绝记录，供应商 Token/费用仍为 unknown。
- A10 BLOCKED，高风险。p4_live.py:2077–2102 的 detached、进程存在和事后日志不足。暂停恢复、暂停中停止及撤权有实机记录。以网页仍连接但 detached 为反例，应拒签。请由上层独立记录同一连接断开与重连时间，排除自动重连，绑定同一运行与服务身份，严格在间隔内核对新派发、通信、客观测试和持久写入。缺任一环节或仅有断开前启动、重连后完成均不通过。

下一步由 AG 提交修复版本、测试退出码和新增原始证据，再由 CODEX-SUPPORT 独立复验。未签 P4 整体通过。

## 2026-12-16 · CODEX-SUPPORT 独立复验 AG §15

结论为上轮修复 PASS，本轮证据校验 FAIL，W2C 六个原生窗口 NOT_RUN，A07–A10 逐项 BLOCKED。发现的是审计会放过不完整证据，未发现历史原始记录被改动。通过共享文件交接，请 AG 先修复下列问题并提交对应反例回归，未通过 mh_team 发送或确认读取。

**版本与范围**

HEAD 099efc43431797682647ef8e98bbe22dd3c49e41 加未提交改动。重算 AG 报告 §15.3 四份源码、两份测试 SHA-256，六项全部一致。loader REF-292，P4 loader REF-293。§15.4 的 REF-294、REF-296、REF-298、REF-300、REF-302、REF-304 六个目录均只有 request.json。六份请求的完整 SHA-256 均见 AG 报告且重算匹配，源码清单、配置、P4 loader 与当前一致。检查时 p4_loader_ready() 为 False，无 active.json。未重载、授权或启动。

- `.local/mcp-venv/bin/python -B -m unittest tests/test_p4_orchestration.py tests/test_p4_live_integration.py -k test_w2c -v` 退出 0，8/8 PASS。真实 stdio 和本地 SSE 连接测试通过，执行端为替身。未重复全量回归。
- `env -u P4_SKIP_NATIVE_RPC .local/mcp-venv/bin/python -B -` 调用 p4_live.audit_run(d)，上节五个历史 run 与 request 绑定不变，全部 PASS、native_rpc_verified=true。再仅在内存替换 read 返回值，五次错误 approval、四次清空已有 budget_usage、五次伪造 total_turns_dispatched=999 均被拒绝，脚本退出 0。新字段单独表示累计值，未改写历史检查点。
- 独立反例复验用同一 Python 入口运行 tests.test_p4_live_integration.P4LiveIntegrationTests 的 test_w2c1 至 test_w2c4。仅在测试模块 audit_run 调用期间用 unittest.mock.patch.object 包装 p4_live.read、_read_jsonl、Path.read_text，按下列条件替换内存返回值。四项原测试仍全部通过，退出 0，故以下拒绝要求均判 FAIL。PASS_OFFLINE_VERIFIED 表示注入了原生读取替身，PASS_SURROGATE 表示跳过原生核验。

**请 AG 修复的高风险反例**

1. A07，multi_harness/scheduling/p4_live.py:2405–2432 audit_run。删去三个 stale_epoch_rejections 的 before 和 after，仍 PASS_OFFLINE_VERIFIED。两边缺失被当作相等。应强制校验两份完整快照、拒绝原因和旧身份。现有三项只覆盖读、发消息和直接验代次，须另从派发入口提交旧任命，证明无新增原生调用。
2. A08，multi_harness/scheduling/p4_engineering.py:588–603 audit_fallback_revision。将 acceptance-events.jsonl 读值替换为仅含 task_id 和 at_ns 的三行，build、review、consume 分别为 1、2、3 纳秒，仍 PASS_OFFLINE_VERIFIED。应拒绝运行前批准，核对事件唯一性、身份、版本、审查时间及 consume 终态后批准，避免同名事件覆盖。
3. A09，p4_live.py:2434–2506 audit_run。消息和委托删除 before/after 仍分别 PASS_OFFLINE_VERIFIED、PASS_SURROGATE。并发两份快照仅保留 active_leases 中的 request_id 仍 PASS_SURROGATE。应校验全部预算、表计数和租约内容，绑定本次请求。p4_live.py:1701、1751、1840 与 p4_channel.py:518 写死 native_calls_added=0，须用实际调用记录求差。并发场景直接调用 require_concurrency_slot，需验证真实额外派发入口。消息窗口 3/3 轮同时耗尽，orchestrator.py:1980–1981 先查消息，宜隔离轮次条件，预算变化须重新审批。
4. A10，p4_live.py:2515–2556 audit_run。仅把断开事件的 client_id、service_pid、service_sid 改为无关值，时间不变，仍 PASS_SURROGATE。应绑定同一服务和连接，排除第二个仍在线的客户端。3037–3044 的 reconnect 只追加操作者事件，需独立连接证据，并核对断开区间内实际测试及写入记录。

复验条件为上述缺失或错配证据均明确拒绝，正常对照仍通过。修复后重新核对文件摘要和请求绑定，再由有权操作者决定实机窗口。不得沿用与新源码不匹配的请求。

## 2026-12-16 · AG 三轮修复后独立复验 · CODEX-SUPPORT

四类已报告问题的定向代码复验 PASS。已通过项目 AntigravityAdapter 向核实过项目和工作目录的原 AG 开发会话发送 W2C-FIX-1216-CS 及 R2、R3 两次返修，逐次核对 USER_INPUT 和 PLANNER_RESPONSE DONE，最终交付于本地 10:40。通信使用原生桥接，未使用 mh_team。AG 修改实现及测试，复审者仅追加本记录。

基线 099efc43431797682647ef8e98bbe22dd3c49e41 加未提交改动，P4 loader SHA-256 为 REF-327，通用 loader 仍为 REF-292。最终文件 SHA-256 如下。

- multi_harness/scheduling/orchestrator.py 2cea3f2d6ccaf076472944d1ae503e9c54cc6e3f8ebe4b7260d058f687995bac
- multi_harness/scheduling/p4_live.py REF-328
- multi_harness/scheduling/p4_channel.py 622a0c84e9b6d2c21a6af9fe6c0560e82b26cb69f08b5eadcaba9324f18a9faf
- multi_harness/scheduling/p4_engineering.py REF-205
- tests/test_p4_orchestration.py 498c0fac927f5db7eb9e44e3f1675d63daeec021de617da965b1295b5807b843
- tests/test_p4_live_integration.py REF-329

`.local/mcp-venv/bin/python -B -m unittest tests/test_p4_orchestration.py tests/test_p4_live_integration.py -k test_w2c -q` 退出 0，8/8 PASS。真实 stdio、SSE 断开与 HTTP 重连握手通过，原生执行端为替身。未重跑全量。独立复用上节内存替换方法，在六个场景正常审计成功后逐项注入异常，两个脚本各跑四个集成测试，退出码均为 0，12+6 项均被明确拒绝。第一版漏过后六项，第二版修复，第三版修正真实入口默认重连等待为剩余时限内最多 60 秒并区分派发记录和原生核验。

- A07 两项。旧代次拒绝快照两边同时缺失、两边消息数同为负值均拒绝。旧派发准备入口有替身覆盖。
- A08 五项。批准早于运行、重复事件、错误 SHA、错误审查人、build 批准早于独立审查结束均拒绝。
- A09 六项。消息、委托、并发三种场景分别缺失或裁剪快照，以及前后 native_dispatch_records 同为负值均拒绝。派发文件数量只表示尝试数，原生审计另核对真实调用。未据此签署新实机零增量。
- A10 五项。客户端、服务进程、服务会话分别错配，第二客户端在线、无关重连编号均拒绝。默认等待参数下本地握手已测，未用真实浏览器验证关闭并重开网页。

`env -u P4_SKIP_NATIVE_RPC .local/mcp-venv/bin/python -B -` 逐个调用 audit_run(d)，退出 0。上文五个历史运行的 request SHA 均与原表一致，五次 PASS 且 native_rpc_verified=true。git diff --check 退出 0。六个 W2C 目录仍仅有 request.json，均与最终 P4 loader 不匹配，旧请求不可沿用。未新增授权，无活动通道。W2C 新实机 NOT_RUN，A07–A10 整项仍 BLOCKED。下一步由有权操作者按最终版本重新准备和审批实机窗口，A09 消息场景现需 4 轮上限，A10 使用同一浏览器重开观察页握手，旧的手工补记命令已禁用。

## 2026-12-16 · W2C-PREP-1216-CS 六份申请独立复审

申请内容 6/6 PASS。通过项目 AntigravityAdapter 通知既有 AG 开发会话，核对项目、目录、USER_INPUT 和 PLANNER_RESPONSE DONE，未使用 mh_team。AG 回复的六组编号与摘要逐项匹配本机原件。

| 窗口 | profile | run 前缀 | request.json SHA-256 |
|---|---|---|---|
| W2C-1 | control_handoff_epoch | REF-330 | REF-331 |
| W2C-2 | engineering_fallback | REF-332 | REF-333 |
| W2C-3a | a09_peer_budget | REF-210 | REF-334 |
| W2C-3b | a09_delegate_budget | REF-211 | REF-335 |
| W2C-3c | a09_concurrency_budget | REF-336 | REF-337 |
| W2C-4 | detached_disconnect | REF-213 | REF-338 |

复验用 .local/mcp-venv/bin/python -B - 只读重算 SHA-256，执行 _check_w2c_request 或 validate_fallback_request 及 build_goal_plan，退出 0。39 个源码文件与 R3 一致，P4 loader 为 REF-327，配置摘要为 REF-325。原 22 份请求摘要均未变。六份新申请目录各仅含 request.json。相对旧六份，除运行编号、文件清单和加载摘要，只有 3a 轮次上限从 3 调至 4，避免同时耗尽消息和轮次。

每窗 2 个会话、300 秒、并发 1、零重试、额外同伴消息上限 0。W2C-2 为 6 轮、委托 1、替代 1，工具限 claim_artifact/get_message/read_artifact/write_artifact。其余各 4 轮、零委托、零替代，限 list_workers/get_message/send_message。合计最多 26 轮，供应商 Token 与费用不可硬控。

启动就绪 BLOCKED。复审时 p4_loader_ready() 为 False，未发现 active.json。未重载、未批准、未启动。实际执行前需重载并核实同版服务、逐窗批准对应摘要和工具。W2C 实机 NOT_RUN，A07–A10 整项状态不变。

## 2026-12-16 · W2C-LIVE-1216-CS 六窗实机独立复审

用户批准上节六个具体请求各执行一次。经项目 AntigravityAdapter 通知原 AG 开发会话，核实 USER_INPUT 与 PLANNER_RESPONSE DONE。首次检测旧服务后未启动，用户完成重载，复核 p4_loader_ready=True 后通知 AG 顺序执行。开发交接用原生桥接，窗口内工具通信走 mh_team。CODEX-SUPPORT 独立负责 A10 上层客户端与只读审计。未重放、未改源码、未新增申请。

沿用上节六组 run/request SHA-256 与 R3 源码、配置摘要。复算 request、started、spent 授权链和源码清单，六库 integrity_check 均 ok，foreign_key_check 无异常。逐窗核实上次关闭早于下次启动，六份 spent 均在，最终无 active.json。实用 20/26 轮含初始化，供应商 Token 与费用 unknown。独立运行 `env -u P4_SKIP_NATIVE_RPC .local/mcp-venv/bin/python -B -m multi_harness.scheduling.p4_live audit --id "$id"`，并读取 audit_run、SQLite、拒绝记录和断连事件。五次 PASS 均为 native_rpc_verified=true。本次未重跑替身测试。

| 窗口 | 终态 | 轮次 / 派发 | 原生审计 / 退出码 | 独立核验 |
|---|---|---|---|---|
| W2C-1 | completed | 4 / 2 | PASS / 0 | AG 第 1 代交给 Codex 第 2 代。旧读、发、验代次、派发准备均拒绝，前后快照相等。 |
| W2C-2 | idle_blocked | 2 / 0 | FAIL / 1 | 两端已初始化，无任命、派发、委托、替代或产物，三任务均未启动。 |
| W2C-3a | completed | 3 / 1 | PASS / 0 | 尚余一轮，真实发送触发 peer message budget exhausted。 |
| W2C-3b | idle_blocked | 3 / 1 | PASS / 0 | design 已批准，delegate budget exhausted，verify 未任命。符合预期。 |
| W2C-3c | completed | 4 / 2 | PASS / 0 | 在途时命中 concurrency budget exhausted，两项最终顺序完成，反例构造限制见下。 |
| W2C-4 | completed | 4 / 2 | PASS / 0 | 实际上层 SSE 连接断开，服务端重连 HTTP 200，客户端独立校验回执匹配。 |

**高风险，A08 实机 BLOCKED。** engineering_fallback 下 multi_harness/scheduling/p4_live.py:952–953、1055 的 make_live_codex_bindings / make_live_ag_bindings 仅为 eng.PROFILE 配置模块路径。profiles.json 两端路径均为空，作者不可写，p4_resource_audit 在 build 选人时记录 Codex required_paths_outside_effective_scope，AG required_tools_outside_effective_scope。上轮替身未覆盖该实机分支。请 AG 让两个工程场景共用已批准的受管模块路径，保留 AG 只读及 primary 禁写，补两端真实绑定构造回归。修复后须按新摘要复审、重载、重新申请 W2C-2，不能复用已消费授权。

**A07、A09 证据边界。** 三个预算负例的四项预算、九项账表计数、活动租约快照前后一致，派发记录增量为零。A07 旧派发准备使用历史请求与构造的租约令牌（p4_live.py:1960）。A09 并发探针在真实窗口中直接构造第二租约并写数据库，再走 prepare 拒绝及撤销（1824–1846）。因此可签拒绝与零净增量，不能据此证明全程无临时写入或正常入口签发了第二租约。严格有效租约反例待补，建议保留正常申请入口与原生派发边界的独立证据。

**A10 断连子项 PASS。** 独立 HTTP 客户端收到真实服务首条事件，第一波已派发后关闭连接。以服务记录断开为 0 秒，第二波派发 +8.7871、读取 +12.7627、终态 +15.7449、正文与读回执摘要验证落盘 +15.7472、关闭 +15.7504、重连 +15.7834。无并存客户端。验证的是上层 SSE 连接，未操作浏览器关页。P4 整体仍 BLOCKED。

## 2026-12-16 · W2C-POSTFIX-1216-CS 修复复验与 W2C-2 重申请

代码定向复审 PASS，申请核验 PASS，修复后实机 NOT_RUN。通过项目 AntigravityAdapter 联系核实过项目与工作目录的原 AG 开发会话，确认三轮修复及通过后单独发送的 prepare 通知和回复。未使用 mh_team 传达开发任务。未改变上节历史签署。

基线 099efc43431797682647ef8e98bbe22dd3c49e41 加工作区改动。最终 multi_harness/scheduling/p4_live.py SHA-256 为 REF-206，tests/test_p4_live_integration.py 为 REF-207，P4 loader 为 REF-002。

- `.local/mcp-venv/bin/python -B -m unittest tests/test_p4_orchestration.py tests/test_p4_live_integration.py -k test_w2c -q` 9/9 退出 0。真实 stdio 配合替身执行端，未进行新原生派发。独立 Python 内存检查均退出 0，未重跑全量。
- A08 在 make_live_codex_bindings 和 make_live_ag_bindings 捕获实际传给权限检查的参数，原生连接替换为测试对象。六种场景两端共 12 组，修复前仅 fallback 两端失败，修复后全过。两种工程场景限 normalize.py，Codex 受管写，AG 只读，primary 禁写，非工程场景无路径、无写入权限。
- A07 追踪 Coordination.claim 签发对象和两次派发准备参数，修复前第二次不匹配，最终均匹配。首版接受无关令牌摘要，返修后与第一波在途快照交叉核对，替换为无关 SHA 被拒绝。
- A09 首版嵌套 run_wave 的 SQLite 跟踪发现 4 次 UPDATE p4_tasks。返修后独立包裹 Coordination.claim，第一槽在途时第二槽 pending，申请返回 None，连接 total_changes 差 0，原租约身份、阶段、令牌及期限未变。第二版允许期限早于拒绝时间，最终版拒绝前后期限不一致、两者均过期、写入增量为 1、缺申请结果及错误申请者。
- 清除 P4_SKIP_NATIVE_RPC 后只读 audit_run 复查上节六窗，仍为五次原生 PASS、旧 W2C-2 idle_blocked。旧 W2C-1 与 W2C-3c 按已执行请求摘要标记 legacy_unverified。严格租约证据仅完成自动化验证，旧记录不能升级为新实机证明。

新 W2C-2 编号前缀 REF-208，request.json SHA-256 为 REF-339。只读重算 39 份源码、加载摘要与配置，执行 validate_fallback_request 和 build_goal_plan，退出 0。旧 28 份请求摘要不变，仅新增一个目录且仅有申请。相对旧 REF-332 仅 run、files、p4_loader_digest 变化。2 会话、6 轮、300 秒、并发 1、委托和替代各 1、额外消息及重试 0，工具限 claim_artifact/get_message/read_artifact/write_artifact。未重载或授权，p4_loader_ready=False，无 active.json。需按新摘要审批并核实服务重载后才可执行。

## 2026-12-16 · W2C-2-LIVE-1216-CS 实机独立复审

**新 W2C-2 / A08 替代与工程交付子项 PASS。** 用户仅批准上节新申请 REF-208，request SHA-256 REF-339，P4 loader REF-002。启动前双方确认 p4_loader_ready=True，源码、配置和请求匹配，无活动授权。经 AntigravityAdapter 向既有 AG 开发会话送达，核实 USER_INPUT 与最终 PLANNER_RESPONSE DONE。AG 仅执行一次，窗口内使用真实 Codex、Antigravity 和 mh_team，未使用替身或重放旧窗口。

CODEX-SUPPORT 用 `env -u P4_SKIP_NATIVE_RPC .local/mcp-venv/bin/python -B -` 调用 p4_live.audit_run(d)，退出 0，audit=PASS，native_rpc_verified、engineering_verified、fallback_substitution_verified 均为 true。另只读复算 request、started、spent、计划、配置和源码绑定，SQLite integrity_check=ok、foreign_key_check 为空。终态 completed，67.899 秒，6/6 轮含初始化、同伴消息 0、委托 1、替代 1。4 次派发与终态、3 项任命、4 条读取事件、1 个版本、1 条独立审查。已核实 closed.json、spent.json 存在，active.json 不存在。供应商 Token 和费用仍未知。

实机 profiles.json 确认两端仅允许 normalize.py，Codex 可受管写，AG 只读。主方案因限制被拒，第二次 build 采用合规替代产生 v1，SHA-256 REF-326。按受限检查器重算 5 组输入通过，末组 [9,-3,2,2,1] 得 [-3,1,2,9]。核对 tw_reviews、acceptance-events.jsonl 和派发终态，build、review、consume 均 completed/approved 且版本摘要相同。consume 在 review 批准后 9.245 毫秒派发。旧 REF-332 保留失败结论。本次不覆盖 A07 与 A09 新租约反例实机验证，未签 P4 整体通过。

## 2026-12-16 · LEASE-LIVE-1216-CS 独立复审

A07 旧租约拒派、A09 并发租约拒绝两项实机反例均 PASS，native_rpc_verified=true，lease_counterexample_mode=strict_verified。用户授权两份申请经独立复审后由双方通信执行。经项目 AntigravityAdapter 向原 AG 开发会话分别发送准备与执行通知，执行通知绑定下表精确摘要。窗口内使用真实原生会话和 mh_team，无替身。历史两份 legacy_unverified 结论原样保留。

| 场景 | run 前缀 | request SHA-256 | 终态 | 用时 |
|---|---|---|---|---|
| W2C-1 | REF-209 | REF-340 | completed | 34.492 秒 |
| W2C-3c | REF-212 | REF-341 | completed | 31.331 秒 |

申请复核 2/2 通过。原 29 份 request 摘要未变，仅新增上表两份。相对原场景仅 run、files、p4_loader_digest 变化。独立重算 39 份源码，加载摘要 REF-002，配置一致，p4_loader_ready=True。两窗均 2 会话、4/4 轮含初始化、并发 1、300 秒上限，额外消息、委托、替代、重试均 0。供应商 Token 和费用未知。

独立执行 env -u P4_SKIP_NATIVE_RPC .local/mcp-venv/bin/python -B - 调用 p4_live.audit_run(d)，退出 0。另核对 request、started、closed、spent、计划摘要、SQLite 完整性与外键、任务、任命、派发和终态时序。两窗均有 2 组派发与原生终态，第二窗在第一窗关闭 13.272 秒后启动。最终无 active.json。

- A07 核对 a07-stale-epoch-proof.json 和 tw_assignments。AG 第 1 代交接给 Codex 第 2 代，在途交接被拒，原租约不变。旧派发使用的令牌 SHA-256 与第一波在途快照独立重算值一致，绑定原任务、请求和执行者。旧读、旧发送、旧代次校验及旧派发准备全部被拒，前后快照相同，新增派发 0，任务 completed/approved。
- A09 核对 a09-budget-rejections.jsonl 与两次派发时间。AG 占用唯一并发槽时，Codex 空闲且第二项待领取。正常 Coordination.claim 返回 None，命中 concurrency budget exhausted。申请连接 SQLite total_changes 增量 0，在途租约期限前后一致且覆盖拒绝时刻，账本与派发零增量。第一项终态后 11.078 毫秒才派发第二项，两项均 completed/approved。

本轮两项严格租约证据已补齐。结论限上述两项，P4 整体验收由总控合账。
