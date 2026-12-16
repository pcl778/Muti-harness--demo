# Multi-Harness Workbench

**FROZEN — Development Discontinued / Research Prototype Archived**

2026-12-16 停止主动开发。建议先读[最终复盘](docs/FINAL_RETROSPECTIVE.md)，再按[项目状态](PROJECT_STATUS.md)查验收证据。

MHW 研究如何让 Codex 与 Antigravity 在各自的原生会话中协作。网页断开后，本地程序继续执行已批准的任务，人可以回到客户端接手。可复用的实现包括会话适配、消息持久化、动态岗位、预算限制、交付验收和有限返工。

A01–A10 已正式签署，A11–A12 通过本地交叉复审。A13、A14 和 V1 最终签署未执行。Claude 与工作区管理实验单独保留。社区产品已覆盖大量目标能力，个人持续维护和模型调用成本超过预期收益。剩余 P5、V2、V3 均冻结。

公开版仅提供脱敏快照，历史编号和摘要的说明见[归档索引](PROJECT_STATUS.md#归档索引)。

## 本地运行与测试

仓库提供研究模块与命令行工具。封版使用 Python 3.12.16，已有环境可直接执行最后两条命令。新环境按锁定版本安装，完整安装复现未验收。

```sh
python3.12 -m venv .local/mcp-venv
.local/mcp-venv/bin/python -m pip install -r requirements-mcp.lock
.local/mcp-venv/bin/python -B -m multi_harness.scheduling.local_service --help
.local/mcp-venv/bin/python -B -m unittest discover -s tests -v
```

查看已有运行库副本可执行 `.local/mcp-venv/bin/python -B -m multi_harness.scheduling.local_service status --db "$DB_COPY"`，其中 DB_COPY 指向副本。私有配置、会话与运行库不随仓库分发。旧授权已失效，勿重放历史任务。

[工程契约](docs/V1_ENGINEERING_CONTRACT.md) · [实施路线](docs/IMPLEMENTATION_PLAN.md) · [设计决策](docs/decisions/) · [实验与签署](docs/research/) · [源码](multi_harness/) · [测试](tests/)
