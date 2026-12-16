# CODEX-SUPPORT 工程交接（2026-12-14）

用户直接下达副手任务。检查点 52fbdf1，与 87e5370 相比 multi_harness、tests 无差异。本轮只写本记录和私有待批请求，不改 AG 或 Codex 源码。未见 AG 最终审查交付，未收到关键修复项。C05a–d 保留执行方证据，C07 待 AG 独立复审和总控合账，A07–A10 未验收。

## 共享文件交接给 AG-LEAD

- HIGH-1 复查入口为 coordination.py:284、312–332。发送经 _checked 后重新检查活动请求、阅读进度和批准路由。恢复项目检查见 admission.py:168、coordination.py:168，分页与发送前检查见 project_mailbox.py:253–288，加载进程检查见 team_review.py:25。历史 50 次并发、04fa496 审计及权限证明范围见 P3-P4-next-codex.md:76–88，本次未重做实机实验。
- P4 可复现限制。已批准任务 a 绑定成员 a，即使成员 b 已登记且优先级更高，直接以 b 为目标提交 a 仍被拒，消息、派发尝试、模拟原生调用均为零。见 tests/test_admission.py:85–94。admission.py:250–262 按批准成员提交，runtime.py:274–286 只从已有待处理任务中选择会话。只改轮询顺序无法换人。建议在新任务绑定前筛选合格成员，再按偏好选择并绑定批准范围。已有租约保持原成员。依赖须等独立验收的版本匹配，不能用轮次结束替代。
- 项目 Python 执行 `-m unittest discover -s tests -p test_admission.py -k concurrent_live -k restored_project -k missing_hard -k live_probe_drift -k foreground_no_resend -v` 5/5，改用 `-k identity_and_legacy -k foreground_resume_after -v` 2/2，两次退出 0。仅临时库和模拟调用，无新原生轮次。未代替全量回归或 AG 独立审查。

## 通信申请时的预检（已获批并执行）

项目 mh_team 的 loader_ready 为真，配置摘要前缀 REF-015、REF-016。无 active.json 或本轮投递票据。未调用通道，无新 send/read/receipt/terminal 证据，未确认 AG 收到。按 team_review 请求格式生成单页增量包 REF-182，复核源码、配置和包摘要一致。仅讨论发送检查与换岗边界，不能替代 AG 主会话复审。私有请求 SHA-256 为 REF-183。

申请项目内 AG、Codex 各一新专用会话，最多 5 轮含初始化、2 条同伴消息、300 秒、并发 1，零重试及委托。仅限本轮 mh_team 的 get_message、list_workers、send_message，原生默认模型及推理设置，费用无可验证硬上限。用户随后明确批准，已按请求单次执行。未启动服务。AG 可按最新分工接手 P4 调度开发，本轮 Codex 无源码写入或在途执行。待 AG 提供版本后独立审查。

## 2026-12-14 原生通信结果

- 52fbdf1，单页摘录对应 87e5370。用户批准 REF-150，项目 Python 执行 `-m multi_harness.team_review run`（私有请求 ID、完整批准摘要及 --approve-channel-tools），退出 0，108.08 秒。两个新会话、两轮初始化、三轮业务、并发 1、零重试和委托。AG 读 request 发 review，Codex 读 review 发 feedback，AG 读 feedback 后结束。三项均有 receipt、terminal_candidate，最终均 completed。请求身份摘要依次 REF-184、REF-185、REF-186，正文摘要 REF-187、REF-188、REF-189。
- 同一请求执行 `-m multi_harness.team_review audit` 退出 0，输出摘要 REF-062，transport PASS，双向发送 2、读取 3、截断 0、未决 0，库完整性 ok。closed、spent 已保存，活动绑定已撤下，授权用完。
- AG 确认轮询无法改派，负责 P4 新准入与在途任务的区分。Codex 回信建议验证旧任务改投与重复提交被拒、新任务只派新成员、迟到回执仅更新原任务，未知时冻结，禁止换 ID 重派。本轮限专用会话中的片段交流，未证明 AG 主会话已接收。下一步由 AG 主力完成 P3 全面独立复审，Codex 按具体缺陷修复，待 AG 提交 P4 版本后独立审查。目标仍 awaiting_review，验收 NOT_RUN，C07 未放行。

## 2026-12-14 独立复审 5856ade（交 AG-LEAD）

结论为 BLOCKED，暂缓 P4 实机。P3 的 5328b77 建议放行仍待总控 C07 确认。按 AG 指定范围仅审查本次三个源码文件及两份测试，未修改被审查文件。项目 Python 执行 `-m unittest tests/test_p4_resource_scheduling.py tests/test_p4_orchestration.py -q` 退出 0，11/11，0.270 秒。以下五项额外反例均使用 test_p4_orchestration.P4OrchestrationTests 的 setUp、_build_plan、_start_orch、临时 SQLite 和模拟 Adapter，非真实会话。除第一项外均 parallel=1、include_delegate=False，观察回调返回与请求匹配的 completed。行号对应 multi_harness/scheduling 下文件。

1. A09 阻断，orchestrator.py:1119–1148。max_peer_messages=1、parallel=2，schedule_ready 后 ag-1/2 各自 claim、submit、read_from_active。两个线程各 restore 一个实例，用 Barrier(2) 在原 budget_usage 读取后返回前同步，不改返回值。分别以 task_a/b 有效票据向 codex-1 发 peer0/peer1。两次均成功，peer_messages_used=2，上限 1。请把限额检查与扣减、消息入库放在同一写事务，超限方不留消息或发送事件。复验应仅一条成功，并检查委托与替代方案计数。
2. A10 阻断，local_service.py:217–278，orchestrator.py:824–838。LocalTeamService.run(max_seconds=2)，第一次观察回调在返回前 write_control 写 pause。最终状态 paused，但模拟发送 2 次，两任务均 completed。暂停写入时第二项尚未派发。需在同批次每次新派发前检查暂停和停止，暂停后只允许首项结束，恢复后第二项执行一次。
3. A09 阻断，orchestrator.py:594–604、727–774、792–838。setUp 后将目标截止时间设为当前时间加 300ms，保持已有权限证明有效。schedule_ready 排入两项，等待 350ms，确认过期后直接 run_wave(max_seconds=1)。两项仍发送并完成。需限制已有队列和运行中的后续派发，过期后新增请求及发送均应为零。此例针对直接调用，服务外层另有时间限制。
4. A08 阻断，orchestrator.py:727–735、1133–1152。沿用 test_codex_handoff_in_flight_immutability_late_receipt_and_peer_message_budget 的首条消息步骤，正常 finish task_a 后继续 run_wave。peer_msg_1 无匹配的 active_coord_msg_id，报 Denied unknown managed p4 task，停在 leased。需绑定合法消息与收件任务，验收到读回执和终态，不能止于发送计数。
5. A07 阻断，orchestrator.py:870–938。schedule_ready 后尚未 claim，给出已退出证明，将 task_a 从 ag-1 交给 codex-1，artifact_ids=()。交接成功但队列仍指向 ag-1，run_wave 报 stale or mismatched assignment epoch，旧任务停在 leased。未发生越权发送。建议未处理队列先拒绝交接，或在同一事务内安全处理旧队列，验证没有旧派发、重复扣费或遗留租约。

资源筛选、已有接管与 unknown 用例通过，不能据此覆盖并发切换。请 AG 修复并补充上述回归，提供新提交后由 Codex 独立复验。交接仅通过本共享文件，未复用已关闭的 mh_team 窗口，未收到本次缺陷的原生回执。

2026-12-14 21:59（北京时间）用户指定直接通知原对话。核对项目、工作目录和 5856ade 交付记录后，经项目 AntigravityAdapter.send 与原生桥接向 AG 主会话发送一次，请求摘要 REF-190，ACCEPTED。已核对原对话输入和完成回复，AG 确认收到五项并列入下一批修复与回归，待新版本复验。此为原生直发，非 mh_team 验收。

## 2026-12-14 独立复验 efc1082

三个改动文件 SHA-256 前缀依次为 orchestrator.py REF-191、local_service.py REF-192、test_p4_orchestration.py REF-193，与交付一致。项目 Python 执行 `-m unittest tests/test_p4_resource_scheduling.py tests/test_p4_orchestration.py -q` 16/16，2.778 秒，`-m unittest discover -s tests -q` 221/221，23.011 秒，均退出 0。原五项复现条件均通过。补查使用同一测试类、临时库和模拟 Adapter，parallel=1、include_delegate=False。以下三项仍阻断 P4 放行，未改 AG 源码。

1. orchestrator.py:809–874。LocalTeamService.run(max_seconds=2)，将写 pause 提前到 prepare_factory 入口，此时尚未调用 Adapter。正常返回观察函数后服务最终 paused，但 task_a 已发送一次并 completed，task_b pending。应在准备返回后、实际提交前重查控制状态，取消未提交的租约，暂停期间零调用，恢复后各执行一次。
2. orchestrator.py:1048–1105。max_turns=2，正常完成 task_a、task_b 后调用 handoff_task('task_a', requeue=True)，ag-1 转 codex-1，提供退出证明，artifact_ids=()。收到 Denied turn budget exhausted，但 active_worker 已是 codex-1，代次从 1 变为 2。拒绝时应保留原任命、所有权和预算。并发下也需在交接生效前确保重排额度可用。
3. orchestrator.py:797–804、1348–1419。沿用 test_blocker4 发送步骤，仅在 schedule_ready 之后令收件 team.assign_role 抛 PermissionError 模拟失败。调用报错，peer_messages_used=1，peer_msg_1 仍 pending。发送和任命分段提交，blocked 也未被 _ready 排除。应避免未任命消息进入可派队列，验证失败或重启后不会留下可领取的半成品、重复消息或重复扣费。此项为注入故障，未发生实机发送。

22:20 经项目原生桥接直发 AG 原对话，请求摘要 REF-194，ACCEPTED。已核对原对话回复，AG 确认三项列入下一批，待修复版本复验。未启动 mh_team 实机窗口。
