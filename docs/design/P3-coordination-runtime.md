# P3 本地协调核心

基线 00a1195，工程契约 1.0-baseline，遵循 ADR-002、004、006、007、008。范围限本模块、对应测试及本设计。只做离线实验，零真实模型调用，不变更审批。独立复审待安排。

## 目标与验证约定

可信宿主从原生结果中取出提议，绑定已核实的会话、已完成任务及项目。模型只提交数据。允许不同会话在项目上限内同时工作。断电后可以查回未决请求，不因超时推断未投递。

预先约定以独立数据库连接争抢同一会话、不同会话同时进入模拟发送、并发满额、跨项目冒用、重复与冲突、忙碌与接管、过期旧凭证、提交中崩溃、已接收未终止、核对缺证、额度与循环上限作为本地检查。原 72 项保持不变。真实 A04–A06 仍按工程契约验收。

## 选型与边界

沿用仓库 P3 消息存储设计和 P3-reuse-first-agent-communication 检查点的候选评估。复用 00a1195 的 MessageStore、Dispatcher 和 SessionGuard，使用 Python 3.9+ 标准库 sqlite3（PSF，SQLite 公有领域，https://sqlite.org/lang_transaction.html）。不引入 Temporal 服务或另一套协议。维护成本是依赖仓库内部事务与派发方法，升级时须一同回归。使用独立本地库，禁止其他派发器或旧写入口同时管理这些会话。退出时停止领取，先核对并隔离未决执行，保留库及日志，再停用本模块。旧派发器不能接管未决记录。


## Implementation and evidence (2026-12-14)

This implementation is a local coordination-core prototype. The registered members are bound to native SessionRef and project; discover returns only registered allowed peers. A trusted host seeds root tasks. An observed completed native request may produce a structured proposal whose sender and parent are bound by the host, not supplied by the model. The proposal gate verifies target, ID and payload conflict, completed source, ownership, hop and task/delegation budgets. Conversation messages may revisit a member within the hop budget; recursive delegation remains prohibited. Task count is not a hard token, cost or elapsed-time budget.

SQLite BEGIN IMMEDIATE, native-session uniqueness, task ownership index, lease token and project parallel cap prevent double claims by cooperating connections. The ledger records intent before the native side effect, then native receipt, then terminal proof. Leased-but-unsubmitted tasks may return to pending; submitting/busy tasks become unknown on expiry or independently verified host restart. No blind replay. Reconciliation requires authoritative evidence and proof that the prior executor was isolated; these flags are trusted-host attestations, not proof supplied by the model, and not yet backed by a production OS supervisor. An acknowledged message cannot be reconciled as not delivered. Lease renewal extends ownership, not budget, and cannot renew an unresolved submitting RPC. A busy task remains independently tracked after human takeover; no new claims. Guard and DB fences cannot atomically stop an already in-flight native action or block native UI writers; that limitation remains explicit.

Reuse the existing MessageStore/Dispatcher transaction and receipt machinery. Default submit still uses the MCP mailbox notification path. The explicit host-owned handoff_instruction path is only for separately authorized bounded text-result routes; it must never be used to replay or substitute a refused MCP tool invocation. The prototype's discovery is a host API, not yet an actual model-callable discovery tool. No new third-party framework or protocol dependency.

The actual native Codex implementation turn was interrupted at its bounded observation deadline after writing the module and draft design. The host independently inspected the stopped turn and source scope, then wrote tests and fixed conversational hop behavior, explicit restart fence, host handoff path, and lease renewal. Antigravity provided a separate architecture design (not code acceptance). Both reports and native identifiers are retained privately.

Tests: 86/86 full regression, including 14 new coordination tests. Two independent connections contest the same member, different workers reach simulated send concurrently, project cap blocks a third, persisted takeover blocks claims, expired leases and unknown receipts require verification, old lease invalidated after renewal, proposal source/identity/budget/hops/recursion enforced. A separate Python process exits with code 73 immediately after a simulated external side effect and before a receipt; restart observes submitting -> unknown, and no new send occurs. This is actual process-exit testing with a simulated native side effect, not a real native crash/recovery test.

Reproducible probe: experiments/native_autonomy_probe.py, requiring the prior dedicated relay test and current private native bindings. The host independently reconciled both original native sessions before reuse. Two root tasks were queued; two outstanding native turns observed. Codex and Antigravity each chose their own structured message proposal, independently exchanged their private facts 19 and 42, and both finished with verified sum 61. The same local coordination loop chose queue work, not a prescribed A-to-B order. Durable database: four completed tasks, four acknowledged messages (two root, two peer), four accepted dispatch attempts; no unresolved turns. This is a bounded single-process native experiment, not a daemon, not proof of inference-time overlap, not full native MCP/A2A interoperability. All final replies had real native terminal evidence.

Still open: native MCP permission/discovery in both Harnesses, live discovery API exposure, general persistent runtime/service with OS fencing and reconciliation, real native interruption/restart plus failure injection, shared memory/worktree ownership, independent full-code review and P2 final human takeover/sync, all A01-A06 acceptance. Do not claim P3/P4 release.


## Independent review and late evidence hardening

A second Antigravity review returned a real response and Stop record, but exact long-input correlation did not pass within the observation window. Treat its code excerpts as advisory independent feedback, not final acceptance. The review identified late receipt/terminal loss, takeover race, trusted-host fencing assertions, Guard/DB transaction split and retry exhaustion. Added durable receipt and terminal-candidate observations before state transitions, reject contradictory non-delivery when accepted evidence is retained, reject inconsistent mailbox recovery state, and explicitly check evidence type/identity. New tests exercise receipt and terminal observations arriving after expiry. A late candidate alone never releases unknown. The original live run predates these additive fixes; reran full offline regression after fixes (88/88).

Remaining critical limitations: actual OS-level executor isolation, in-flight native send vs human takeover race, transactional Guard/DB recovery, verified native crash reconciliation, real native MCP discovery/approval and general persistent service. Reconciliation and renewal are trusted host APIs, not permission or budget authority. No final independent full-code gate passed.
