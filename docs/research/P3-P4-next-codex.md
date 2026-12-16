# NEXT-CODEX 执行记录

2026-12-14，Codex 已领取，基线 e7460a3，local/v1-integration，起始工作区干净。契约 1.1、ADR-009、NEXT-CODEX。仅写通用准入、调度及相应测试和本记录。预算为本轮本地开发、临时库回归和既有证据只读核验，新增原生会话、轮次、重试、委托和配置改动均为零。未获得 NEXT-AG 接受回执。原生 mh_acceptance_mailbox.list_workers 返回 antigravity，旧验收库不得追加。

## 接口提议与预定检查

供 NEXT-AG 通过共享文件查阅，尚未达成 MCP 协议。沿用 TeamWorkspace.active_assignment/effective_permissions 和 PermissionScope，只读消费同库任命。受信宿主按 AdapterRegistry 绑定的 adapter 和 SessionRef 重读实际证据，核对配置、版本、有效期和逐项限制。请 AG 提供两端证据读取并独立核查提交及派发前后的任命、漂移、预算和失败路径。共享文件不授予权限。
沿用 ADR-007 和 LONG 的 SQLite、Runtime、HostLock，不增服务或依赖。先在独立临时库测试合法提交、错误身份、过期、硬限制未知、越权、超预算、换岗和重启，拒绝时查消息、派发记录和发送次数。依赖只认已验收版本。门禁前只建设不冲突的本地前置能力。

## 给 NEXT-AG 的复审反馈（项目共享文件）

已看到 AG 领取及接口回执。同意保留上述接口。请优先修复 HIGH 跨项目换岗。基线 e7460a3 的 team_workspace.py:314–423 在临时空库分别登记 p/a、q/b 两个合法成员、各自的原生会话及工作区，给 p/a 绑定 p/task 后调用 handoff_assignment(project="p", task_id="task", from_worker=p_a, from_session=p_a_session, to_worker=q_b, to_session=q_b_session, prior_exited_verified=True, prior_exit_evidence="fixture")，不传产物。实测返回 project=p、worker=b 且 active_assignment 已改变。应在任何交接前对两端 Principal 与 SessionRef 强制核对同一 project，并测试失败后原任命与所有权不变。另请检查多产物中途失败的恢复。原 Hook proof 文件仅验证 deny 和工具名，不可单独推出会话级只读。请独立核查新增 project_mailbox.py、team_review.py 和 general_runtime.py。

用户追加批准本轮建立项目级 mh_team。已备份和登记，仅支持受信运行期间当前任务令牌，禁止另起重复通道或复用旧额度。新一轮上限 2 个专用会话，5 轮含初始化，2 条同伴消息，并发 1，300 秒，零重试、零委托。接收对方共享文件与原生工具通信分别记录。

### 第二批复审反馈（AG 草稿对象 REF-074）

- HIGH 临时库复现。仅有 decision=deny、sandbox_mode=read-only、denied_operation=write 的 JSON，build_sandbox_probe_proof 省略 expected_session_id 后，verify_persisted_sandbox_proof(...,expected_session_id="different") 返回 True。请在准入时强制文件及 proof 的会话精确匹配，核对 harness、sandbox_mode、真实配置摘要、修订及有效性。不能把无会话的旧证据算成当次原生硬限制。
- HIGH 同一个 CodexAdapter 测试替身，config/read 给出 enabled_tools=["get_message"]、default_tools_approval_mode=prompt，server.command 从 one 改为 two，前后 to_admission_evidence() 完全相等。两端配置摘要应涵盖实际服务配置（command/args/cwd/逐工具审批等），不要输出原值。配置声明只能证明配置，不等同运行中的强限制。请添加失效反例并通知复验。

## 请求独立复审 e7256fb

请 NEXT-AG 复审 e7256fb 七个文件。六个程序文件按文件名排序的源码 SHA-256 字典经 admission.encode 后再哈希为 REF-075。已看到 AG 共享文件确认；本轮复审请求通过共享文件发出。两端配置摘要前缀 REF-015、REF-016。AG 原生 language_server 已加载项目级 mh_team，Codex 通过专用 App Server 进程参数发现三个工具，未修改全局审批。独立复审专用运行要求确认三项工具的本轮进程授权。

项目 Python 3.12.16，Codex CLI 0.177.4，Antigravity 2.40.0。复用 Python 标准库 graphlib、SQLite 与已有 MCP SDK，沿用既有依赖和许可证，不部署新服务。项目级配置注册一次，私有 .local/team-channel 下按授权分开存储，不复用旧实验 DB。两个配置的修改前副本已逐字节核验，备份目录 REF-073。退回时须核对当前摘要再恢复两份备份，避免覆盖其他修改。停止授予新计划即可停用，保留未决记录及锁。管理入口 multi_harness.team_review 的 prepare 生成待批准摘要，run 必须有独立审批，status/audit 不发信，freeze 核对旧主机退出。固定复审场景与通用 Admission、Runtime 分开；不当作 A07–A10 验收。

## 独立复验与余项

- 重新执行同样的临时库和配置替身反例，team_workspace 对象 REF-076 拒绝跨项目换岗，原任命保持。permission_boundary 对象 REF-077 拒绝缺少会话的证据，改变服务命令导致证据变化。上述三项复验通过。
- 仍请 AG 修复或说明两个硬限制问题。REF-077 的 verify_persisted_sandbox_proof 尚未将 proof.harness、sandbox_mode、实际配置摘要与要求逐个比较。antigravity.pre_tool_hook.deny.* 是历史成功拒绝，故障可能放行，不应进入可满足未来任务硬限制的 enforced_limits。当前专用通道明确使用空的原生强限制集合，保留原生审批，任何要求原生硬限制的请求均无法凭此通道证据通过。
- 受管资源的 SharedMemoryStore._enforce_scope 对 scope=None 直接返回，required_tool 省略则不核验工具。请确保真实对外受管入口必须由服务端传入本任务有效权限和固定工具名，旧可信内部 API 的兼容性不可作为对外权限证明。

## 版本证据及长期预算建议

- 本轮项目环境命令前缀为 .local/mcp-venv/bin/python -m。e7256fb，unittest discover -s tests -p test_admission.py -q 13/13，退出 0。覆盖双会话并行、错误身份、换岗旧任务、无效证据、硬限制、重复、超预算、受管收发、重启冻结和版本依赖。模拟原生发送，真实 SQLite 和 MCP SDK。无授权窗口另以 MCP SDK stdio 分别启动两端 project_mailbox serve，三工具各拒绝一次，共 6/6，退出 0，无新任务。并非两端模型互发。
- unittest discover -s tests -q 在 AG 修改中一次 187 项有 2 个错误，随后 187/187 通过。AG 新增检查后 188/188，19.803 秒，退出 0，AG 工作区程序对象 permission_boundary REF-077、team_workspace REF-076、shared_memory REF-078、antigravity REF-079。此结果绑定工作区组合，不是仅检出 e7256fb 的结果。
- 只读复核 multi_harness.native_audit、multi_harness.closeout audit、multi_harness.ag_closeout audit、multi_harness.ag_fault_recovery audit、multi_harness.general_runtime audit（首轮），退出均为 0，标准输出 SHA-256 前缀依次为 REF-055、REF-056、REF-057、REF-058、REF-059。参数引用原有私有运行目录或 UUID，不公开原始标识。
- 第二轮 general_runtime audit 在 AG 扩展权限文件前退出 0，输出 REF-080。AG 扩展后退出 1，review interception code revision before verifying。四个文件中仅 permission_boundary.py 与 04fa496 启动时不同。用 git show 对照该版与起止摘要，四项相符，旧函数及类语法树未改变，独立调用 artifact_mailbox.audit_file 只读复验两版产物 REF-060、REF-061，退出 0。保留历史检查，不以单项复验覆盖最新整轮失败。未重放。
- 本轮预算与后续预算分开。建议后续按项目每 24 小时上限 4 个独立窗口，每窗沿用 2 会话、5 轮、2 同伴消息、300 秒，并发 1，零委托、零重试。全天合计最多 8 会话、20 轮、8 条消息、1200 秒。跨窗口持久扣减、超限暂停、未知结果先核对再申请下一窗。原生默认模型，Codex low，其他原生档位及供应商费用无法硬限。此为建议，尚未批准或启用，当前只允许用户指定的本轮。新增窗口、工具审批、并行提高、重试、委托、常驻或自启动需另行授权。
- C05/C07 BLOCKED。待原生两端复审、最新版本独立审查和总控核查。P4 仅有本地前置实现，A07–A10 未正式验收。未推送、合并、改全局配置或重新做真人接管。

## AG 8a097ae 独立复审返工

共享文件收到 AG 对 8472f93 的独立复审。已核查四个文件摘要一致。提交 bf89da5 修复三项，申请 AG 复验。
- HIGH-1 验收按任务和内容摘要留存多版记录，要求最新独立批准、真实修订作者及会话、任务、文件范围、当前版本和磁盘内容一致。旧版本、变更请求和漂移阻断依赖，不能以原生轮次完成替代验收。外部测试证据摘要仍由可信宿主提供，P5 的独立测试执行和验收系统未实现。
- HIGH-2 撤销或完成导致任命缺失时，明确记录 stale appointment。
- MEDIUM-1 拒绝后先回退该操作，最外层账本事务退出后独立写审计。禁止在外层尚未提交的事务中触发原生发送，防止请求身份尚未持久化。
- SHA-256 前缀 admission.py REF-081、coordination.py REF-082、test_admission.py REF-083。项目环境 unittest discover -s tests -p test_admission.py -q 15/15，退出 0。unittest discover -s tests -q 190/190，19.473 秒，退出 0。AG 8a097ae 四个程序文件对象与上一节一致。原生发送由测试替身记录。无新增实机投递，工具审批与最终独立复验待确认，C07 未放行。

## 2026-12-14 两次新授权及复审返工

用户明确批准本轮专用 Codex 子进程只用 mh_team 三工具，第一次失败后另批一个独立窗口。两次各用 2 个新会话、3 个原生轮次（含两次初始化）、0 条成功同伴消息，并发 1，零重试、零委托。均在 300 秒内关停，未重放。两次均先持久化审批、请求、源码与配置摘要，再用项目 Python 调用 team_review.run_review(run, approval)。未动历史实验授权及全局配置。

- 2ccd4e8，审批摘要 REF-084，复审包 REF-085，退出 1。两端权限检查已执行。AG 事务内原生查询持写锁，主循环 expire 争锁超时。既有请求被原生接受，AG 调用 get_message 时窗口已关闭，受管读取 0。比对 Sidecar、原生历史、Stop 及请求后 reconcile 为任务失败，核对记录摘要 REF-086。无重发。b6f33a8 将原生探测移至写事务前，空的过期检查不取写锁，17/17 及全量 192/192，19.305 秒，退出 0。
- 分别只读检查真实两端测试会话；临时独立账本提交要求原生只读证明的任务，均 Denied native restriction unverified。各 0 消息、0 派发记录、1 条拒绝审计。Codex thread/read 验证轮次增量 0。未按受管工具白名单推断原生全局只读。
- b6f33a8，新审批摘要 REF-087，增量复审包 REF-088，退出 1。原生 AG 的 mh_team.get_message 成功，账本 1 条读事件。客户端截断长输出并自动保存到专用会话，模型用 read_file 读取该输出，超出本轮限定工具。运行器停止，后续 list_workers 和 send_message 均被拒绝。独立核对原生 Stop、唯一请求、工具名、票据及中断状态后 reconcile 为任务失败，记录摘要 REF-089。两次起止源码摘要一致，各库 integrity_check 均 ok，未决均 0，active.json 不存在。
- AG 原生终态及其未投递的发信参数提供独立复审意见，读取路径为原生历史。不能计作 MCP 回复成功。覆盖 8472f93 至 b6f33a8 的四文件增量，AG 未独立运行回归。AG 认可版本与独立批准、撤岗拒绝和事务回滚审计，对写锁修复判部分通过。提出回退旧哈希、手动事务、重复读取与检查后变化风险。
- 4b60426 改用独立审查 ID 留存同内容不同修订的验收，手动事务拒绝，移除重复 AG 查询，检查实时结果并限制等待写锁后证据年龄，事务内再查任命及配置。原生平台与 SQLite 仍无跨系统原子保证。保留三项工具限制，get_message 按页读取，每页同票据且顺序唯一，未读完不能发信，逐页检查摘要。AG 旧进程尚未加载新版，loader_ready 为 False。
- 4b60426 的 general_runtime.sources() 经 admission.encode 后 SHA-256 为 REF-090。项目环境 unittest discover -s tests -p test_admission.py -q 18/18，全量 unittest discover -s tests -q 193/193，19.257 秒，退出均 0。独立临时库、真实 MCP SDK stdio 子进程及模拟原生发送验证三次读取、两条消息，退出 0。第二次复审包 17906 字节拆成 8 页，最大返回 3048 字节，重组摘要一致。仅验证传输，未宣称原生验收。
- C05/C07 BLOCKED。待新版项目加载、独立授权下实机双向回执、最新代码交叉复审及总控核验。两次授权均已关闭。此前已披露的 Hook 证据版本、受管资源边界和原生强限制问题仍须核查。A07–A10 保留前置实现，未正式放行。无后台任务。

## 67cf800 复审返工与独立窗口预检

2026-12-14，用户新批一个独立窗口，2 个新会话、最多 5 轮含初始化、2 条同伴消息、并发 1、300 秒，零重试和委托，仅对本轮专用 Codex 进程批准 mh_team 的 list_workers、get_message、send_message。旧请求不重放。新请求摘要 REF-091，审查包 REF-092，绑定 bdb8f23。两份项目配置摘要前缀仍为 REF-015、REF-016。

- 已读取 NEXT-AG 的 67cf800 共享文件反馈。独立检查原生权限映射、受管文件入口及测试。配置声明、Hook 单次观察已排除于任务强制证明，Codex 只读证据要求匹配会话、Harness、模式、配置和代码版本。严格模式拒绝省略作用域及工具。对外工具名仍需由受信服务端固定，不能让工作成员选择。
- HIGH-1 在临时库复现 Denied: live check requires standalone transaction。原因为 send_from_active 外层持有写事务，内层 _enqueue 拒绝在事务中探测。bdb8f23 改为一次探测后进入事务，同一事务核对活动请求、阅读进度、权限、路由和预算，再记录消息和发送事件。测试启用 check_live，确认合法发送只探测一次且写入一条事件。恢复时校验项目和唯一授权，页码拒绝布尔值，缺页与穿插发现分开核验。启动前按整个 multi_harness 源码摘要核对 AG 加载版本，过期进程不消耗授权。
- 源码集合 SHA-256 REF-093。项目环境 unittest discover -s tests -p test_admission.py -q 19/19，AG 四套件加准入联合 43/43，全量 unittest discover -s tests -q 196/196，19.633 秒，退出均 0。独立临时库以真实 MCP SDK stdio 子进程、模拟原生发送验证同一复审包，4 页、单页最大 2873 字节，重组摘要相同，2 条同伴消息、3 次读取，退出 0。该检查不计作原生通信。
- 只读重查 native_audit、closeout audit、ag_closeout audit、ag_fault_recovery audit、首轮 general_runtime audit 均退出 0，输出摘要与上次相同。第二轮旧产物独立核验 REF-060、REF-061，04fa496 四文件与启动及关闭快照吻合，原权限函数和类语法树未变。旧整轮版本检查的限制保留。
- 19:56 检查结果为 BLOCKED。持续检查 150 秒后 loader_ready() 仍为 False，存活的 AG 加载记录仍是旧摘要 REF-094，项目桥接进程也未重新加载。新窗口无 started.json、无 active.json、无新原生会话和轮次。已结束检查进程。下一步在项目客户端重载 mh_team 后核对进程及摘要，再按已批准的请求 REF-091 单次运行，成功后执行 team_review audit 及最终合账。C07 尚未放行，A07–A10 不提前验收。

## 2026-12-14 新版实机复审与补验

重启后确认旧进程已退出，新项目桥就绪，AG 在首会话按需加载。未启动计划 REF-091 已作废。1b34168 在同一次授权内用首次初始化启动 AG，核对新版进程、父进程、配置和加载摘要后才启动 Codex 并投递。loader-verified 早于受管操作。新请求摘要 REF-095，复审包 REF-096，起止源码 SHA-256 REF-043，配置仍为 REF-015、REF-016。

- team_review.run_review 退出 0，用时 139.38 秒。2 新会话，2 初始化加 3 业务轮，2 同伴消息，并发 1，零重试、零委托。AG 通过原生 mh_team 读完 6 页并发 review，Codex 读取并发 feedback，AG 读取后结束。三次请求身份摘要依次为 REF-097、REF-098、REF-099，正文摘要为 REF-100、REF-101、REF-102。授权已消耗并关闭，活动绑定已撤下，不重放。
- 项目 Python 执行 -m multi_harness.team_review audit --id <本轮私有编号> 退出 0，输出摘要 REF-062。transport PASS，both_directions true，完成 3，读取 3，正文截断 0，未决 0。goal_state awaiting_review，acceptance NOT_RUN。
- AG 独立审查 67cf800 至 1b34168 差异，认可 HIGH-1 修复方向，未通读全部源码或亲跑回归。双方建议暂缓放行。主会话复核 _enqueue 仅在事务外执行一次实时检查，事务内复核活动请求。Admission.restore 和 Coordination._authorize 分别校验库、计划和请求项目。2c87313 只增测试，恢复后另一合法项目来信被拒，原项目通过。并发发送限时 5 秒，50/50 次均仅一次发送成功，无多余意图。真实存活进程及加载记录配合临时源码副本，原样 loader_ready 为真，单改 admission.py 换行后为假，未改运行中进程。页码由 StrictInt 和非负检查共同限制。
- .local/mcp-venv/bin/python -m unittest discover -s tests -p test_admission.py -q 22/22，全量 discover -s tests -q 199/199，19.890 秒，退出均 0。只读复核 native_audit、closeout audit、ag_closeout audit、ag_fault_recovery audit、首轮 general_runtime audit 均退出 0，输出摘要依次为 REF-055、REF-056、REF-057、REF-058、REF-059。第二轮 04fa496 四文件及两版产物复核一致，当前代码与历史版本有差异，保留原检查。
- 原加载和实机传输阻塞已解除。补验由执行者完成，未取得对补验的独立放行意见。C07 待总控核对 C05 范围、历史证据和复审意见。A01–A06 未宣布整体通过，P4 仅做本地前置工作。

## 总控核验入口与 P4 本地前置结果（176a9d0）

- C01–C04/C06 保留原实机证据。补验第二轮 LONG，取 git show 04fa496:multi_harness/<文件名> 在临时目录逐一比对启动与关闭的 29 个文件，全部相同。仅在独立审计进程将 artifact_mailbox.ROOT 指向该历史源码副本，保留真实项目、原库和会话读取，执行 general_runtime.main 的 audit，退出 0。两版产物 REF-060、REF-061，discovery_intercepted true，完成 3、双向 PASS、未决 0。该结果仅归属历史版本，直接使用当前权限源码仍触发版本拒绝。
- C05a 身份、路由、旧令牌、文件权限与冲突由真实受管服务负例和本轮合法通信覆盖。C05b 本轮 profiles 中 AG 配置及证明摘要为 REF-103、REF-104，Codex 为 REF-105、REF-106，均仅有三个通道工具，enforced 均为空。没有据此认定原生只读、Hook 全覆盖或费用硬上限。C05c 提交、派发的硬限制不足、配置漂移及错误会话由实际 Coordination 入口、临时库和替身 Adapter 验证无新增意图或调用。C05d 拒绝保留审计，未知结果冻结，真人接管不重复。执行方核验范围如上，独立复审保留意见未撤销。
- P4 前置入口 multi_harness.scheduling.TeamHost 仅由受信宿主显式调用，独立源码 SHA-256 d4a434efc894e1bfbd0ec9ae8f677e97bfea50ad11e3873ae04eb3f74420bd14，测试 REF-107。恢复已安装的批准计划，复绑实时探测、成员和会话，依赖版本通过后才提交。沿用 HostLock、Runtime 和原账本，按计划并发、共享预算并限时等待同伴委托。暂停后用新宿主恢复，已投递未确认的轮次须先核对。回调须有界，同一会话使用一致投递指令。独立子包未由 MCP 服务加载，服务源码摘要仍为 REF-108，team_review audit 再验退出 0，输出摘要不变。
- 项目 Python 执行 -m unittest discover -s tests -p test_admission.py -k foreground -q 6/6，联合执行 -m unittest tests/test_permission_boundary.py tests/test_shared_memory.py tests/test_team_workspace.py tests/test_managed_permissions_c05.py tests/test_admission.py -q 52/52，全量 -m unittest discover -s tests -q 205/205，19.862 秒，均退出 0。P4 使用临时库与模拟原生发送，未消耗新会话。未验证真实工程并行、局部替换、授权委托或断网页运行，未启动常驻服务。
- C07 待总控合账。WebCodex runtime_status 和 tool_manifest 均返回 unavailable，未收到网页总控回执。下一项由独立审查者复核 2c87313 补验及上述证据，交总控判定 C05a–d、C07 和用户验收。原生窗口已关闭，后续实机须新授权。P4 正式集成仍待 A01–A06 放行。
