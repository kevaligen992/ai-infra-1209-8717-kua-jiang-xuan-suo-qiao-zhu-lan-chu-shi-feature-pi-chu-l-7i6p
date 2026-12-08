> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# 跨江悬索桥主缆除湿特征版本兼容与露点断连兜底引擎 (`bridge_dehum_feats`)

针对跨江悬索桥主缆主动除湿系统设计的纯 Python 3.11 标准库后端特征装配与契约服务。面对桥梁养护工程中多代传感固件并存（v1 相对湿度/缆温帧与 v2 露点裕度/绝干焓值/导流板压差帧）、高频遥测时间穿越以及汛期高湿环境下的露点仪断连工况，本服务提供防未来标签泄漏、跨版本特征桥接、三级断连兜底、流式 Welford 归一化、批推理掩码不变性及契约版本热切换能力。

## 核心子系统

- `cable_stream_guard`: 时间点位（Point-in-Time）特征流守卫，剔除或拦截未来钢丝锈蚀标签及决策后送风动作泄漏字段，规范化 UTC 时间戳与主缆索跨编号（含 BOM、全角数字与零宽字符清洗）。
- `dewpoint_schema_bridge`: v1/v2 除湿契约双向转换适配器（Magnus-Tetens 露点与湿空气比焓换算）、特征变换依赖 DAG 环路检测及基于 `config_hash` 的编译计划缓存失效。
- `airflow_welford_stat`: 单遍 Welford 在线均值/方差归约与标准化引擎，避免高基线偏置下的灾难性相消与零方差除零异常，支持跨桥塔状态合并。
- `hygro_outage_mux`: 三级露点仪断连兜底多路选择器（实时主传感器 -> 同缆邻跨插值 -> 桥塔季节历史基线），输出显式溯源标记与极端物理漂移 OOD 告警，支持 `config_hash` 联动刷新。
- `pylon_batch_packer`: 动态填充与掩码打包器，保证 `batch=1` 单跨装配与 `batch=N` 桥塔批次推理在数值上的严格一致性，同时对极端对数几率执行溢出截断。
- `bridge_contract_vault`: 基于 SQLite WAL 模式与 `BEGIN IMMEDIATE` 乐观锁的特征契约版本库，支持升版、回滚与不可写路径只读降级，并在变更后向关联模块广播 `config_hash` 失效信号。
- `dehum_feat_audit`: SHA-256 哈希链式特征血缘与断连兜底审计账本，支持 `fsync` + `os.replace` 原子导出与整链防篡改核验。
- `cable_drift_probe`: PSI / KS 分布漂移与兜底覆盖率评估探针，对空正样本集、空预测切片与全负分桶输出结构化边界状态码。
- `cable_recovery_guard`: 雷暴期断连续算守卫，按每股索状态机（`ONLINE -> OUTAGE -> RECONNECT_PENDING`）执行重连连续确认告警闭锁、系统裁定兜底边界（有界等待 -> 迎风邻跨插值 -> 桥塔基线）、单索股坏数据隔离、掉电检查点续算（逐帧一致、不重发、不错位）与可核对监测特征单（SHA-256 行哈希链 + 特征单摘要核验）。

## 快速运行

仅依赖 Python 3.11 标准库，无需安装第三方包。

```bash
# 运行全部单元测试与端到端测试
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v

# 运行正常工况演示与降级断连演示
PYTHONPATH=src python3 -m bridge_dehum_feats.cli demo
PYTHONPATH=src python3 -m bridge_dehum_feats.cli degraded

# 运行雷暴断连 + 掉电续算一致性演示，并导出/核验监测特征单
PYTHONPATH=src python3 -m bridge_dehum_feats.cli recovery-demo --output /tmp/sheet.json
PYTHONPATH=src python3 -m bridge_dehum_feats.cli sheet-verify --input /tmp/sheet.json

# 启动 HTTP JSON 服务（默认监听 127.0.0.1:21717）
PYTHONPATH=src python3 -m bridge_dehum_feats.server --host 127.0.0.1 --port 21717
```

## CLI 子命令

- `demo`: 加载正常主缆除湿帧，完成守卫清洗、v1/v2 桥接、Welford 标准化、批打包与审计落链。
- `degraded`: 加载露点仪断连与脏数据遥测帧，展示邻跨插值、桥塔基线兜底、OOD 识别及空分桶漂移诊断。
- `recovery-demo`: 加载雷暴断连遥测流，演示重连跃变闭锁、兜底边界裁定、单索股隔离与掉电续算逐帧一致性核验，输出可核对监测特征单。
- `sheet-verify --input <path>`: 核验导出的监测特征单（行哈希链、重发/错位/篡改检测）。
- `transform --input <path>`: 对指定 JSON 帧文件执行端到端特征装配。
- `contract list|upgrade|rollback`: 查询、升版或回滚 SQLite WAL 中的除湿特征契约并广播缓存失效。
- `drift --baseline <path> --live <path>`: 对比基线与实时特征帧，计算 PSI、KS 与兜底占比。

## HTTP API 端点

- `GET /healthz`: 服务健康状态、存储模式与当前契约 `config_hash`。
- `GET /routes`: 返回全部可调用接口清单。
- `GET /api/bridge/contracts`: 列出全部主缆除湿特征契约版本与当前激活版本。
- `POST /api/bridge/contracts/upgrade`: 基于乐观锁版本号将契约升版并触发下游缓存失效。
- `POST /api/bridge/contracts/rollback`: 回滚至指定历史契约版本并重新广播 `config_hash`。
- `POST /api/bridge/features/assemble`: 接收混合 v1/v2 主缆遥测帧数组，返回标准化、带溯源与批掩码特征帧。
- `GET /api/bridge/audit`: 获取最新 SHA-256 血缘审计条目与链完整性核验结果。
- `POST /api/bridge/drift`: 对提交的基线/实时帧执行 PSI/KS 漂移与降级覆盖率评估。
- `POST /api/bridge/recovery/report`: 对提交的遥测流执行掉电续算一致性核验（检查点恢复 vs 单趟基线），返回恢复报告与可核对监测特征单。
