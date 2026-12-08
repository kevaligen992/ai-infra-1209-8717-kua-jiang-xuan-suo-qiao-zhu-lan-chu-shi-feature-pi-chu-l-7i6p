# 跨江悬索桥主缆除湿特征版本兼容与露点断连兜底设计文档

## 1. 背景与工程目标

跨江悬索桥主缆内部长期处于高湿江风与昼夜温差环境中，养护部门通过送入干空气维持主缆内部低露点差以抑制高强钢丝应力腐蚀。由于全桥跨度大、主缆分跨多，南北两岸往往并存不同年份部署的采集终端：早期 v1 终端上报相对湿度、缆温、环境温与风管风量，新一代 v2 终端直接上报露点裕度、绝干比焓、导流板压差及送风量。在特征在线装配阶段，系统必须同时解决四类工程挑战：

1. **特征时间穿越防护**：离线评估或遥测重放中混入的未来钢丝锈蚀等级标签及调度后干空气增压动作，必须在进入模型推理前按决策截止时间（Point-in-Time）彻底剥离。
2. **多代契约双向适配与依赖校验**：v1/v2 特征帧必须依据 Magnus-Tetens 湿空气热力学方程完成双向推导，且特征变换图须通过拓扑环路检查。
3. **露点仪断连三级兜底与数值稳定性**：汛期雷暴或江雾常导致局部露点仪离线、返回非有限值或全量程漂移，系统需按“实时主传感器 -> 同缆邻跨插值 -> 桥塔季节历史基线”平滑降级，同时保证高基准压力下的在线方差计算不发生灾难性相消，且单跨与多跨批打包输出一致。
4. **契约热升版与全链路一致性**：契约参数在 SQLite WAL 中受乐观锁保护，升版或回滚生成的 `config_hash` 须立即使下游转换计划、基线缓存和审计上下文同步失效。

## 2. 总体架构与模块边界

系统采用严格的有向无环依赖分层，各业务子系统以独立子包形式存在，仅通过 `contracts.py` 与 `service.py` 暴露接口：

```text
feature_router (端到端装配编排 / CLI / HTTP 服务入口)
 ├── cable_stream_guard      (时间点位防泄漏守卫与索跨/UTC规范化)
 ├── airflow_welford_stat    (单遍 Welford 在线标准化与零方差保护)
 ├── pylon_batch_packer      (动态填充掩码与 batch=1 / batch=N 不变性)
 ├── cable_drift_probe       (PSI/KS 漂移与空分桶边界诊断)
 ├── cable_recovery_guard    (断连续算守卫：重连确认、兜底边界裁定、掉电检查点、特征单)
 └── bridge_contract_vault   (SQLite WAL 乐观锁契约库与只读降级)
       ├── dewpoint_schema_bridge  (v1/v2 热力学桥接与 DAG 环路检查)
       ├── hygro_outage_mux        (三级露点断连兜底与 OOD 越界检测)
       └── dehum_feat_audit        (SHA-256 哈希链审计账本与原子导出)
```

顶层 `bridge_wal_db.py` 封装 SQLite WAL 连接管理、`BEGIN IMMEDIATE` 事务重试及不可写路径探测；`feature_router.py` 负责串联输入清洗、契约解析、三级兜底、版本桥接、流式标准化、批打包与审计落盘。

## 3. 核心算法与故障兜底策略

### 3.1 防时间穿越与脏数据清洗

`cable_stream_guard` 对每条传入帧执行 NFKC 规范化，剥离 UTF-8 BOM、零宽字符、表情符号与全角标点，统一将时间戳折算为带时区基准的 UTC 秒值。若帧时间晚于 `decision_cutoff_utc`，整帧判定为未来窗口越界；若同帧混入黑名单前缀或字段（如 `corrosion_label_t_plus`、`future_wire_loss_pct`、`post_decision_supply_flow_m3h`、`post_action_purge_kw`），按严格模式拒绝或按清洗模式剥离并累加 `leakage_blocked_count`。

### 3.2 热力学桥接与环路拦截

`dewpoint_schema_bridge` 基于 Magnus-Tetens 经验公式（$a=17.625, b=243.04^\circ\text{C}$）由 `(cable_temp_c, rh_pct)` 计算露点温度 $T_d$，进而得到 `dewpoint_margin_c = cable_temp_c - T_d` 与绝干空气比焓 `anhydrous_enthalpy_kj`；逆向转换时由比焓与露点裕度数值求解缆温并反推相对湿度。所有衍生规则在装配前经三色 DFS 校验 `transform_dag`，发现任意环路立即抛出 `SchemaDagCycleError` 并给出完整环路径。

### 3.3 三级断连兜底与 OOD 检测

`hygro_outage_mux` 首先判定主传感帧状态（如 `OFFLINE`、`DISCONNECTED`、`STALE`）及物理合法性（非 `NaN/Inf` 且 `0 < rh_pct <= 100`）。失效时优先检索同一主缆最近两个健康邻跨，按距跨桩号倒数距离加权插值；若同缆邻跨亦不可用，则回退至 `configs/cable_span_baselines.json` 中对应桥塔与季节桶的历史基线。最终帧结合当前契约 `ood_bounds` 标记 `ood_flag` 与具体越界维度。

### 3.4 在线统计与批推理不变性

`airflow_welford_stat` 采用 Welford 递推更新均值与平方和 $M_2$，在高偏置导流板压差（约 $10^5\text{ Pa}$）场景下保持精确方差；当样本不足或 $\sigma^2 \le 10^{-12}$ 时返回标准化值 `0.0` 并置位 `zero_variance_guarded`。`pylon_batch_packer` 在按跨序列填充至最大长度后，所有归约计算均严格乘以有效掩码，确保同一索跨在 `batch=1` 单独推理与 `batch=N` 混批推理时输出偏差低于 $10^{-12}$。

## 4. 数据持久化、缓存失效与并发控制

契约状态持久化于 SQLite WAL 数据库（`bridge_dehum_contracts` 与 `bridge_contract_events` 表）。每次升版或回滚均通过 `BEGIN IMMEDIATE` 获取写锁并校对 `WHERE version = expected_version`，若发生并发版本冲突则抛出乐观锁冲突异常。当数据库所在目录存在常规阻塞文件或无写权限时，自动切换至基于种子 JSON 的内存只读快照（`storage_mode="READ_ONLY_FALLBACK"`），保障线上特征装配不中断。契约变更提交后立即计算新 `config_hash`，向 `dewpoint_schema_bridge`、`hygro_outage_mux` 与 `dehum_feat_audit` 广播失效通知。

## 5. 可观测性、审计与漂移评估

`dehum_feat_audit` 为每次特征装配、契约切换与缓存失效生成不可抵赖的 SHA-256 哈希链条目，支持整链核验及基于临时文件、`os.fsync` 与 `os.replace` 的原子 JSON 导出。`cable_drift_probe` 则通过拉普拉斯平滑 PSI（$\epsilon = 10^{-6}$）与两样本 KS 统计量持续评估线上露点裕度与风量分布漂移，在空样本、空正例或全负分桶下输出显式诊断状态码，为养护调度提供可靠依据。

## 6. 雷暴期断连续算守卫（cable_recovery_guard）

针对主缆露点探头在雷暴期频繁断连与桥塔采集箱掉电场景，`cable_recovery_guard` 以纯确定性流式状态机提供五类保证：

1. **先确认连续再预警**：每股索维护 `ONLINE/OUTAGE/RECONNECT_PENDING/ISOLATED` 相位机。重连后首帧跃变（$|\Delta T_{\text{margin}}| > $ `reconnect_jump_c`）仅标记溯源，索股须连续 `confirm_frames` 帧稳定（相邻差 $\le$ `stability_tolerance_c`）才恢复告警资格；未确认期间越限帧输出 `SUPPRESSED/PENDING_CONFIRMATION`，全桥锈蚀告警要求 `bridge_alarm_quorum` 个已确认索股同时越限，彻底阻断跃变引发的误警扩散。
2. **系统裁定兜底边界**：断连后由裁定器计算有界宽限窗 $g$（凝露风险与迎风因子收缩、上下界钳制），窗内 `HOLD_LAST_AND_WAIT` 保持最后健康值，窗外优先迎风邻跨倒数距离加权插值（避免桥塔均线抹平迎风索凝露），无健康邻跨方回退桥塔季节基线；$g$ 恒有上界，系统不死等探头、不耽误除湿。
3. **掉电续算逐帧一致**：检查点持久化每股索 `(span_id, seq)` 游标、相位、乱序缓冲与四通道 Welford 原始累加状态；重启恢复后重放遥测流，已处理帧按游标 O(1) 抑制（不重发），每股索发射序号严格单调（不错位），仅尾部帧全量重算，续算耗时与峰值内存均不超过原单趟基线，恢复报告输出三项硬判定。
4. **单索股坏数据隔离**：非有限/越量程载荷按股计数，达到 `quarantine_bad_threshold` 即将该股隔离（`ISOLATED`），隔离帧不进入 Welford 统计与特征单，其他索股逐位不受影响；该股恢复健康帧后必须重新走重连确认窗口。
5. **可核对监测特征单**：每行携带 `row_hash = sha256(prev|canonical(row))` 哈希链，表尾 `sheet_digest` 覆盖表头、索股汇总与计数；核验器检测篡改、重发（重复 `frame_seq`）与错位（序号回退），并输出首个断点位置，支撑养护交接的可核对交付。

策略参数（确认帧数、稳定容差、宽限窗、迎风索清单、告警 quorum）集中于 `configs/cable_recovery_policy.json`，演示遥测流见 `sample_data/thunderstorm_reconnect_frames.json`。
