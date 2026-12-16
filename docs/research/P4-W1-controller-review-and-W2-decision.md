# W1 总控独立复核与 W2 最小修复决定

- 日期：2026-12-15
- 基线：ac64005（W1 实际运行源码 861a98b），契约 V1.1 / ADR-009；C07 已签署。
- 依据：docs/research/P4-native-team-ag-report.md 第 8.1–8.6 节；W1 REF-001；docs/design/P4-native-team-acceptance.md。
- 决策：W1 整轮 BLOCKED，已通过的实机子项证据保留；批准第 8.5 节 W2 最小代码修复与本地回归/独立审查。该决定不是 W2 新实机模型、额度、工具或全局配置批准。

## 总控本轮独立核验
1. 原始命令 .local/mcp-venv/bin/python -m multi_harness.scheduling.p4_live audit --id <W1私有编号> 退出 1，run did not complete: BLOCKED。未修改审计或闭环状态。
2. 只读 SQLite integrity_check=ok，任务共 5 条（3 completed、1 busy、1 pending），dispatch_attempts=4，tw_assignments=5；4 read + 3 send 共 7 个事件。turns_used=7/8（含 2 初始化与已预留任务，不等于 7 个原生轮次），peer_messages_used=3/4，delegates_used=0，substitutions_used=0。
3. 用只读 Codex thread/read 与 AG 原生 transcript/Stop，对已完成三轮分别执行既有 codex_calls/ag_calls 及 _verify_tool_calls_against_ledger；三轮摘要 REF-143、REF-144、REF-145 各 3 个实际工具调用均匹配。独立原生时间窗重叠 17962.0 ms。仅子项证据通过，未将整轮 audit 改为 PASS。
4. request SHA-256 REF-146；request/start/closed/当前源码集合一致，start 与 request 配置一致，配置相对 85608e3 无改动。无 active.json，spent.json 存在；历史 native_audit 再次 PASS。AG 报告晚到 Stop/撤权后 send 拒绝，保留原始记录；本轮未独立完整复核迟到轮次的全部 transcript。原 busy/未决不得自动重放或改写为成功。
5. 已直接核对 local_service.py:284 附近单波次 min(rem, task_seconds+5) 与 orchestrator.py:1091 附近 drain=True。根因与报告相符。P4 Codex 最新复验文档截至 861a98b，尚未提供针对 W1 的独立签署；须请其补充 W1 复核与修复后的针对性审查。

## W2 执行（AG 主力，Codex 副手）
- 批准仅修复波次调度/时间预算与同伴往复收敛。每波次只推进已选定的一组任务，返回 LocalTeamService 做验收、控制与资源调整；不要仅设置 drain=False 就认定并行与公平性成立。验证双 lane 各可获得独立观测机会，前一轮耗时不吞掉下一轮窗口，实际每次调用仍受项目绝对截止、任务与租约约束；task_seconds=110、lease_seconds=150 作为实机建议，300 秒总上限不变，超时保持 unknown/冻结而非盲重试。对真实并行、临界截止、暂停/恢复/停止、已有预算拒绝、晚到回执、重复派发进行回归。
- 明确入站复核后收敛，除非任务明确要求，不继续发起往复；不能只靠提示词控制预算，保留确定性消息/委托/轮次限制。不可为追求 completed 删除必需测试或放宽审计。
- W2a 提案（待修复独立复验和新摘要批准）：2 个会话、8 轮含初始化、2 条同伴消息、1 次委托预算、300 秒、并发 2、零重试，3 个现有 mh_team 工具。仅验证可授权子集；需在波次间执行有证据的 rebalance、pause/resume 与 stop/禁重放（如相互冲突，分新窗口，不能复用旧授权）。补齐真实预算上限撞满负例。确保至少一次合规同伴请求/读取；不要求固定模型正文或硬编码往返。
- W2b 是完成原 A08 等剩余必需门禁的后续计划，并非可随意省略的需求：真实有限委托、依赖按验收版本派发、局部不可行方案替代、隔离受管产物写入/读取、客观测试及独立审查；实机换岗/旧代次拒派及 W2a 未覆盖项亦须补齐。先确定最小工具能力/路径/预算并独立审批；产物三工具本身不等于显式委托接口。分阶段运行，按原验收表逐条判定。全部 A07–A10 通过方可 P4 收口。
- AG 先完成修复/回归并提交版本；Codex 针对 W1 证据与最新修复只读独立复验，尽量减少低额度无效重复工作。随后生成新 W2a request，重新核对配置/源码/加载器/工具范围，重载 AG mh_team，操作者批准精确摘要后启动。不得重放 W1。
- 本轮仅总控核验及批准代码任务；未启动 W2，未获得新原生任务接收回执。Codex 两份未跟踪审查记录保留、不代为提交。
