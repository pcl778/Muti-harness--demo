# P5 证据账本

- 日期：2026-12-16
- 依据：V1 工程契约 1.1、ADR-001–009、P5-A11-A14-execution.md
- 用户批准新版 P4 基线。P5-0 已冻结，A11、A12 本地交叉复审 PASS，A13–A14 均 NOT_RUN。
- 任务书、计划、模型自述和文件写入不等于运行通过。

## 阶段状态

| 项目 | 状态 | 说明 |
|---|---|---|
| P4 A07–A10 | PASS | P4-final-controller-signoff.md |
| P5-0 P4 基线冻结 | PASS | 用户批准返修版，AG 本地提交 2c37c7d，Codex 核验通过 |
| A11 质量门禁 | PASS | P5-A11-CS，工作区四份 SHA，未提交 |
| A12 有限返工 | PASS | P5-A12-CS，工作区四份 SHA，未提交 |
| A13 真实双 Harness 项目 | NOT_RUN | 依赖 A11、A12 |
| A14 干净环境交付 | NOT_RUN | 可准备，最终绑定完整候选版本 |
| V1 最终签署 | NOT_RUN | A01–A14 全 PASS 后 |

## 运行证据字段

evidence_id、acceptance_id、status、source commit/worktree SHA、contract version、config SHA、task/run/request/approval IDs 与摘要、Harness/member/native session、原生工具/消息/回执、command/environment/exit code/test summary、artifact path/SHA、author/reviewer/session/reviewed SHA/report SHA、planned/spent budget、privacy/path scan、failure/recovery/rollback。

## 首批证据

| Evidence | Gate | 状态 | 说明 |
|---|---|---|---|
| P4-FINAL-1216-CS | A07–A10 | PASS | P4-final-controller-signoff.md |
| P5-0-BASELINE | P5-0 | PASS | P5-FREEZE-CS-1216，见下文 |
| P5-CS-REVIEW1-1216 | P5-0 四项返修 | PASS | 26/26 独立检查，264/264 回归，11/11 历史审计 |
| P5-0-CS-1216 | P5-0 | FAIL | 四项内存反例均被误判为 PASS，见下文 |
| P5-A11-CS | A11 | PASS | 定向 34/34，全量 298/298，双向独立复审通过 |
| P5-A12-CS | A12 | PASS | 定向 25/25，全量 323/323，双向独立复审通过 |
| A13 | A13 | NOT_RUN | 无真实项目运行 |
| A14 | A14 | NOT_RUN | 无 clean-room 复现 |

## P5-0-CS-1216 独立复审

Codex 按契约 1.1、ADR-009 复审 AG 实现。HEAD 099efc43431797682647ef8e98bbe22dd3c49e41，八个文件 SHA 与 P4-FINAL-1216-CS 逐项一致。完整 git diff HEAD 共新增 2927 行、删除 83 行，差异 SHA-256 为 REF-342。签署范围 git diff --check 退出 0。另有 P5 筹备文件，不纳入 P4 提交。

项目 .local/mcp-venv/bin/python 3.12.16 加 -B，清除 P4_SKIP_NATIVE_RPC 后逐一执行 p4_live.audit_run，退出 0。签署表 11/11 PASS，native_rpc_verified 均为 true，SQLite 完整性及外键检查通过。重算请求 SHA 与历史复审表一致，重算各自源码清单摘要匹配。仅 REF-208、REF-209、REF-212 绑定当前 loader REF-002，配置摘要 REF-325。项目环境 -m unittest discover -s tests -v 通过 263/263，44.624 秒，-m multi_harness.native_audit 通过，均退出 0。系统 Python 3.9 缺 tomllib，首次回归退出 1，不作通过依据。

以下仅在内存替换读取结果，保留原生历史核验。反例脚本退出 0 表示复现成功。原件未见下述矛盾，保留 P4 历史签署。

- 高风险 A07，p4_live.py:2019–2023、2676。REF-209 的四条旧任命错误换成 database is locked 仍 PASS。应只捕获预期权限异常，按操作校验拒绝原因，其余异常中止。原件四条均为预期原因。
- 高风险 A07，p4_live.py:2657–2664。单独给在途拒绝后 counts.dispatch_attempts 加一仍 PASS。应逐项重验表计数，原件仅 p4_adjustments 加一。
- 高风险 A08，p4_engineering.py:616。REF-208 的 consume 批准时刻改为关闭后 1000 秒仍 PASS。应要求批准不晚于本次 closed.at，原件在关闭前。
- 高风险 A09，p4_live.py:2798、3262。REF-212 追加同请求 delta_zero=false 且 sqlite_total_changes_delta=1 的第二条记录仍 PASS，零增量计数变为 2。应核对预期次数并逐条验证，拒绝冲突或重复。消息和委托分支 2725、2762 同样只取首条。原件三个场景各一条且均为零增量。

仅共享账本交接。project_mailbox.resolve("codex") 返回 no active authorization，未获本轮投递票据及消息编号，mh_team 未发送、未读到回复。未启动新窗口、未重放，新增派发、消息、委托均为 0，供应商额度和费用 unknown。待 AG 交付修复、定向回归和新版摘要后独立复验，由总控核定变更后的签署范围。

待协商事项包括 AG 负责实现、Codex 单独维护反例测试并交 AG 审查，明确 Gate 调用入口及预算持久化接口。A11 要验证形式合法但不存在的测试摘要无法触发下游。A12 要在预留不足和重启后核对所有派发计数。A13 初查 p4_tasks 只有测试摘要，tw_reviews 未含原生会话，不能单凭这两表确认测试和审查独立性。只读导出须排除 native_id、令牌、正文和自由文本，缺证据返回 unknown。A14 需在候选版明确 Python 版本和依赖后独立复现。

## P5-CS-REVIEW1-1216 返修独立复验

2026-12-16，用户授权直接联系 AG。Codex → 项目 AntigravityAdapter.send → FileBridge → 既有 P5-AG-LEAD 开发会话。通过 attach_antigravity 核实原生项目、工作目录及 P5 领取记录。两次桥接均 ACCEPTED、completed，用 read_page 核对两次 USER_INPUT 和对应 PLANNER_RESPONSE DONE。下列摘要为 SHA-256 前缀。未通过 mh_team，未计入 A13。

| 事项 | 请求编号摘要 | 发送正文摘要 | AG 完成回复摘要 |
|---|---|---|---|
| P5-CS-FIX1-1216 四项返修 | REF-343 | REF-344 | REF-345 |
| P5-CS-REVIEW1-1216 复验反馈与分工确认 | REF-346 | REF-347 | REF-348 |

AG 单独修改以下三份文件，Codex 只读复核。HEAD 未变，另五份沿用原签署摘要。八文件 git diff HEAD SHA-256 为 REF-349。

- multi_harness/scheduling/p4_live.py ddcf9b7ca7b8f4bac0a0d46ca20100ef2d867d31548e542b90f723dafb06eda2
- multi_harness/scheduling/p4_engineering.py 80d50c3e1cd0eabfa9fd1511d483fa6a3e940dd23ef2bec7e331b07405e5f62e
- tests/test_p4_live_integration.py c9ee55d6d69db8224bc28d8dc853a69f683b6c4ed93ab72cb800450472de452c
- P4 loader REF-350

复用上节项目环境及原始运行，只在内存替换 read、_read_jsonl 或 Path.read_text 返回值。四类旧任命各注入数据库锁错误，另错配一次原因；逐一增加九种在途账表计数；批准晚于关闭 1 纳秒或 1000 秒；三个预算场景分别追加冲突、重复、删除记录。25 项均按预期原因拒绝，批准恰等于关闭的对照通过，退出 0。

Codex 独立执行 -m unittest discover -s tests -v 通过 264/264（44.872 秒），清除 P4_SKIP_NATIVE_RPC 后逐一 audit_run 通过 11/11，均 native_rpc_verified=true。-m multi_harness.native_audit 和八文件 git diff --check 均通过，退出均为 0。AG 另回报定向 19/19、全量 264/264。双方确认 A11/A12 反例由 Codex 编写、AG 审查，主体实现反向复核。

11 次均为原版实机记录，未以新版启动实机。当前 p4_loader_ready=False。旧申请 REF-351 仅 prepare，摘要已失效，不重放。现有会话桥接发送两次，未新增原生窗口或委托，供应商额度和费用 unknown。待总控核定新版后由 AG 冻结，原签署和初审记录保留。

## P5-FREEZE-CS-1216 用户批准与本地冻结

用户在 Codex 会话中明确批准 P5-CS-REVIEW1-1216 返修基线并要求 AG 本地冻结。AG 于 local/v1-integration 提交 2c37c7dd58c0cddc435133c5601640ec71d6325c，父提交 099efc43431797682647ef8e98bbe22dd3c49e41。Codex 独立执行 git diff --name-only、git show 逐文件重算 SHA、git diff --check 和本地临时克隆状态检查，退出 0。提交仅含八文件，三份按返修摘要，五份按原签署，完整差异与加载摘要同上。独立克隆干净，共享目录保留四份修改及六份未跟踪的筹备文档。未推送、未合并。

实际路径为 Codex → AntigravityAdapter.send → FileBridge → 原 P5-AG-LEAD 会话，经 attach_antigravity 校验项目、目录与既有回执。冻结请求编号摘要 REF-352，正文摘要 REF-353，桥接完成且 read_page 核实 USER_INPUT 与 PLANNER_RESPONSE DONE，回复摘要 REF-354。后续 A11 沿用同一路径，无 mh_team 实机协商或 A13 运行。

## P5-A11-CS 独立复审与返修

基于 2c37c7dd58c0cddc435133c5601640ec71d6325c，契约 1.1。AG 编写实现及正例，Codex 只读复审。Codex 编写独立反例，AG 在 R2 回执中明确审查通过以下最终反例 SHA，之后反例文件未变。R4 回传三份文件 SHA 与现场逐项相符。A11 尚未提交。

- multi_harness/scheduling/acceptance_gate.py efba79fa6856f77248fdc70b08ae016bbe32df98917e66093f3db8db28d3209c
- multi_harness/scheduling/orchestrator.py REF-355
- tests/test_p5_acceptance_gate.py 2ba9e2a8e8a28d8d277511f5ccd9dd5737947adb92aa93151dc3dd2d38706ea7
- tests/test_p5_a11_negatives.py af6e0a72275445c65f3de48fd79cebbacb2d790f596f48a5ab2b29c0aa1e0f52
- 加载摘要 REF-356，项目通道配置 REF-325。

同一原生开发会话通过 AntigravityAdapter 与 FileBridge 直接沟通。每轮核对项目和工作目录、已完成的桥接请求、USER_INPUT 与 PLANNER_RESPONSE DONE。以下为请求编号、正文和 AG 回复的 SHA-256 前缀。启动回复仅为进度。未新开实机窗口，未委托或重放。供应商费用、Token 及额度 unknown。

| 轮次 | 请求编号摘要 | 正文摘要 | 回复摘要 | 交接 |
|---|---|---|---|---|
| START | REF-357 | REF-358 | REF-359 | 接口、文件分工与实际批准入口 |
| R1 | REF-360 | REF-361 | REF-362 | 旧提交、重算摘要、需求变化、批准失败后的错误记录 |
| R2 | REF-363 | REF-364 | REF-365 | 同编号换要求、空回调、回执覆盖、缺字段，AG 复审 29 项 |
| R3 | REF-366 | REF-367 | REF-368 | 契约变化、降低审查要求、重名测试覆盖及正例补全 |
| R4 | REF-369 | REF-370 | REF-371 | 全量初跑 3 errors，恢复 P4 拒绝事务，严格检查契约字段、独立审查及产物编号 |
| PASS | REF-372 | REF-373 | REF-374 | 已反馈复验通过，AG 确认四份摘要 |

实现约束为先由可信主控冻结受管任务并登记独立回执，再比对真实文件和受管版本，批准与验收记录在同一数据库事务写入。旧 P4 接口仅兼容未冻结任务。A11 测试使用临时工作区与模拟执行端，生产接入必须由可信主控提供真实回执。A12 返工需将新版源码与新回执分开记录，不能覆盖原冻结要求。

Codex 最终独立审查 PASS。项目 Python 3.12.16，.local/mcp-venv/bin/python -B -m unittest tests.test_p5_acceptance_gate tests.test_p5_a11_negatives -q 通过 34/34，覆盖 A11-P01 与 N01–N12。检查 34 个方法无重名。中途一次全量因拒绝原因断言不匹配失败，修正后固定四份 SHA 重跑 -m unittest discover -s tests -v 通过 298/298，44.295 秒。清除 P4_SKIP_NATIVE_RPC 后调用 audit_run 通过历史 11/11，native_rpc_verified 均为 true。-m multi_harness.native_audit 通过。git diff --check 与新增文件空白检查通过。以上最终命令均退出 0。

额外内存复验使用测试工厂和临时库，关闭并 restore 后分别验证正例可派发、可信回执摘要与失败报告一致时仍拒绝、零测试拒绝、无审查回执拒绝、批准后磁盘产物漂移阻止派发。5/5 退出 0。未把历史审计或测试替身计作新版实机验收。

## P5-A12-CS 有限返工与回归

基线 2c37c7dd58c0cddc435133c5601640ec71d6325c，契约 1.1。A11 表中 orchestrator.py 摘要对应当时版本，A12 在该文件增加预算与复验检查。AG 负责实现和正例，Codex 只读复审。Codex 编写反例，AG 在 R2、R3 回执中确认最终反例 SHA 并独立审查通过。工作区未提交。

实际通信为 Codex → AntigravityAdapter.send → FileBridge → 原 P5-AG-LEAD 开发会话。逐次核对项目、原会话、请求 completed、原会话 USER_INPUT 正文及 PLANNER_RESPONSE DONE。R2 遇到一次 5 分钟响应超时，另发状态询问，原会话统一回复，未重放。此路径不计作 mh_team 或 A13 双端实机验收。下列为请求编号、正文和最终回复的 SHA-256 前缀。

| P5-A12-CS | 请求 | 正文 | 回复 | 核验 |
|---|---|---|---|---|
| START | REF-375 | REF-376 | REF-377 | 初版 15 项独立反例出现 7 个失败断言 |
| R1 | REF-378 | REF-379 | REF-380 | 首派前冻结、历史回执、失败登记及预留。增测后全量 317/321，退出 1 |
| R2 | REF-381 | REF-382 | REF-383 | 终态、待发过期、在途、批准与返工记录同步 |
| STATUS | REF-384 | REF-385 | REF-383 | 与 R2 同一回复 |
| R3 | REF-386 | REF-387 | REF-388 | 修复轮次重复累计、已失败轮次重复复验、初验批准后再报失败。全量 322/322 后额外发现两条绕过路径 |
| R4 | REF-389 | REF-390 | REF-391 | 未申请返工时直接复验及换岗重派 |
| PASS | REF-392 | REF-393 | REF-394 | AG 确认四份摘要，停止写入 |

最终 SHA-256 与 R4、PASS 回执相符。

- multi_harness/scheduling/rework_controller.py 1d3eb1e3588983d40353ebbc27bd2637e41dac6da5492ec4d2a5deeec6c61290
- multi_harness/scheduling/orchestrator.py 8563248c84bcc382362ba8c6211846da082142822e6de7c0d554dc62d7af88c6
- tests/test_p5_rework.py 5cab43c6df5bbbbca3aa359e325d98d59ea3a654c6ae60a1c9d1cb8e34da531f
- tests/test_p5_a12_negatives.py 7e006c359e0c9c6e45bb8bc516fd7d2f2c5453fd76d388fb359e59def81fce9e
- 加载摘要 REF-395，项目通道配置 REF-325。

Codex 独立复审 PASS。项目 Python 3.12.16，.local/mcp-venv/bin/python -B -m unittest tests.test_p5_rework tests.test_p5_a12_negatives -q 通过 25/25，覆盖 P01–P03、N01–N07。相同环境 -m unittest discover -s tests -v 通过 323/323，46.133 秒。git diff --check、四文件重复方法与行尾空白检查通过。最终命令均退出 0。

临时库另验耗尽与过期时 run_wave 零发送、注入 PASSED 写入失败后批准回滚、第二次返工成功、缺测、unknown、重启前后批准与验收编号一致、拒绝重验已通过或失败轮次、初验后拒绝报失败、消息和委托预留、无返工申请时拒绝复验及换岗重派。均通过，退出 0。测试采用模拟执行端与受控回执，真实重测与独立审查凭据仍须真实主控提供。费用与供应商剩余额度 unknown。未开新实机窗口，未进入 A13。

## 禁止事项

不得将旧 P4 run 计为 A13；不得将模拟 Harness 消息计为原生通信；不得将未执行测试标 PASS；不得用旧版本证据为新版本背书；不得将文件交接描述为原生消息送达；不得虚构供应商额度；不得将任务书完成描述为 A11–A14 已完成。
