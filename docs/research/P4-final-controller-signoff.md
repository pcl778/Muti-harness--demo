# P4 最终总控验收签署

- 编号：P4-FINAL-1216-CS；日期：2026-12-16；决定：**PASS**
- 依据：V1 工程契约 1.1、ADR-009、P4-native-team-acceptance.md、P4-P5-execution-plan.md
- 签署范围：HEAD + 下列八个已验收工作区文件 SHA；不表示修改已提交或发布。

## 冻结基线

- 分支：local/v1-integration
- HEAD：099efc43431797682647ef8e98bbe22dd3c49e41
- P4 loader：REF-002
- 工作区：8 个已跟踪修改，无 staged/untracked/conflict；无 active.json。
- P5-0 要求 Codex 只读审查完整 diff，再形成仅含本 P4 基线的本地提交；不推送、不合并。

| 文件 | SHA-256 |
|---|---|
| docs/research/P4-native-team-ag-report.md | REF-202 |
| docs/research/P4-native-team-codex-review.md | REF-203 |
| multi_harness/scheduling/orchestrator.py | 2cea3f2d6ccaf076472944d1ae503e9c54cc6e3f8ebe4b7260d058f687995bac |
| multi_harness/scheduling/p4_channel.py | 622a0c84e9b6d2c21a6af9fe6c0560e82b26cb69f08b5eadcaba9324f18a9faf |
| multi_harness/scheduling/p4_engineering.py | REF-205 |
| multi_harness/scheduling/p4_live.py | REF-206 |
| tests/test_p4_live_integration.py | REF-207 |
| tests/test_p4_orchestration.py | 498c0fac927f5db7eb9e44e3f1675d63daeec021de617da965b1295b5807b843 |

## 11 个原始实机运行复核

清除 P4_SKIP_NATIVE_RPC 后逐一执行 p4_live.audit_run。全部 audit=PASS、native_rpc_verified=true；SQLite integrity_check=ok、foreign_key_check 为空；无活动授权。

| 运行 ID 前缀 | 覆盖重点 | 结果 |
|---|---|---|
| REF-009 | 双原生并行与通信 | PASS |
| REF-010 | rebalance、在途租约、暂停恢复、轮次边界 | PASS |
| REF-011 | 暂停中停止、撤权、后续派发禁止 | PASS |
| REF-012 | 有界委托 | PASS |
| REF-013 | 受管产物、版本绑定与独立审查 | PASS |
| REF-208 | fallback/substitution 与产物协作 | PASS |
| REF-209 | 旧任命/epoch 拒派与无副作用 | PASS |
| REF-210 | 超消息预算拒绝 | PASS |
| REF-211 | 超委托预算拒绝 | PASS |
| REF-212 | 满并发槽拒绝与零写入增量 | PASS |
| REF-213 | 上层 HTTP/SSE 断连期间本地持续运行 | PASS |

REF-208、REF-209、REF-212 三项严格补测绑定当前 loader。历史失败或 legacy_unverified 运行不作为 PASS 依据，也未重放。

## A07–A10 总控决定

| 门禁 | 决定 | 依据摘要 |
|---|---|---|
| A07 动态岗位 | PASS | rebalance、在途租约保护、旧 epoch 读取/发送/校验/派发准备拒绝且无新增派发 |
| A08 自主协作 | PASS | 双原生并行、有限委托、局部替代、受管产物版本绑定、独立审查和批准后下游读取 |
| A09 资源治理 | PASS | 超消息、超委托、满并发槽及轮次边界拒绝；严格反例无预算/租约/派发副作用 |
| A10 本地独立运行 | PASS | 上层 HTTP/SSE 客户端真实断连 15.7834 秒；期间第二波派发、读取、终态、客观验证和落盘完成；重连回执匹配 |

A10 的 PASS 限定为契约定义的上层控制连接断开，不扩张解释为所有浏览器/操作系统故障均已覆盖。

## 当前回归

- unittest discover：263/263 PASS，43.884 秒，退出码 0。
- git diff --check：PASS。
- multi_harness.native_audit：PASS（native history、receipts、tool calls、mailbox events）。
- P4 loader 与送审值一致。

## 签署

A07、A08、A09、A10 全部 PASS。P4 阶段门禁正式通过；A11–A14 仍 NOT_RUN。P5-0 由 Codex 只读复审八个文件，问题由作者修复并复审；复核通过后仅提交 P4 基线，不推送、不合并、不启动 V2。