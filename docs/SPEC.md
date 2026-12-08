# 跨江悬索桥主缆除湿特征服务接口与算法规范

## 1. 核心数据契约与物理单位

| 字段名 | 类型 | 物理单位 | 有效范围 | 说明 |
| --- | --- | --- | --- | --- |
| `span_id` | `str` | — | `MC-(NORTH\|SOUTH)-(S\|M)\d{2}` | 主缆索跨唯一标识 |
| `observed_at_utc` | `str` | ISO-8601 UTC | — | 传感器采样时间（必须含时区信息） |
| `decision_cutoff_utc` | `str` | ISO-8601 UTC | — | 推理决策时间截止点 |
| `rh_pct` | `float` | `%` | `(0.0, 100.0]` | 主缆内部相对湿度（v1 原生 / v2 派生） |
| `cable_temp_c` | `float` | `°C` | `[-40.0, 80.0]` | 主缆内部钢丝温度 |
| `ambient_temp_c` | `float` | `°C` | `[-40.0, 65.0]` | 桥面外部环境温度 |
| `duct_flow_m3h` | `float` | `m^3/h` | `[0.0, 9000.0]` | v1 除湿风管实测流量 |
| `dewpoint_margin_c` | `float` | `°C` | `[-15.0, 45.0]` | 缆温与露点温差 $T_c - T_d$ |
| `anhydrous_enthalpy_kj` | `float` | `kJ/kg` | `[-30.0, 210.0]` | 湿空气绝干比焓 |
| `baffle_pressure_pa` | `float` | `Pa` | `[94000.0, 108500.0]` | 导流板静压基准 |
| `supply_airflow_m3h` | `float` | `m^3/h` | `[0.0, 8500.0]` | v2 标准化干燥供风量 |

## 2. 核心数学公式与数值容差

### 2.1 Magnus-Tetens 露点与湿空气比焓

给定缆温 $T_c$（°C）与相对湿度 $RH \in (0, 100]$（%）：

$$\gamma(T_c, RH) = \ln\left(\frac{RH}{100}\right) + \frac{17.625 \cdot T_c}{243.04 + T_c}$$

$$T_d = \frac{243.04 \cdot \gamma}{17.625 - \gamma}, \quad \text{dewpoint\_margin\_c} = T_c - T_d$$

饱和水汽压 $e_s(T_c) = 6.112 \exp\left(\frac{17.625 T_c}{243.04 + T_c}\right)$（hPa），实际水汽压 $e = \frac{RH}{100} e_s$，在标准大气压 $P_0 = 1013.25\text{ hPa}$ 下含湿量 $W = 0.62198 \frac{e}{P_0 - e}$，比焓：

$$h = 1.006 T_c + W (2501.0 + 1.86 T_c)\quad (\text{kJ/kg})$$

v1 -> v2 -> v1 往返还原容差：`cable_temp_c` 误差 $\le 0.05^\circ\text{C}$，`rh_pct` 误差 $\le 0.25\%$。

### 2.2 Welford 单遍方差与标准化

对序列样本 $x_k$（$k=1 \dots n$）：

$$\delta_1 = x_k - \mu_{k-1}, \quad \mu_k = \mu_{k-1} + \frac{\delta_1}{k}, \quad \delta_2 = x_k - \mu_k, \quad M_{2,k} = M_{2,k-1} + \delta_1 \delta_2$$

当 $n < 2$ 或 $s^2 = \frac{M_{2,n}}{n-1} \le 10^{-12}$ 时，标准化输出 $z = 0.0$ 并置位 `zero_variance_guarded = true`。对于高基准偏移序列（如 $10^5 + \Delta$），单遍方差与高精度两遍法相对误差 $< 10^{-9}$。

### 2.3 三级断连兜底插值权重

同缆健康邻跨 $p \in \mathcal{P}$ 按跨桩号距离 $d_p = |s_{\text{target}} - s_p|$ 赋予权重：

$$w_p = \frac{1}{\max(d_p, 1.0)}, \quad \hat{x} = \frac{\sum_{p \in \mathcal{P}} w_p x_p}{\sum_{p \in \mathcal{P}} w_p}$$

若邻跨集合为空，则按 `(tower_id, season_bucket)` 读取桥塔季节历史基线。

### 2.4 批打包掩码不变性与极限值保护

对于有效序列长度 $L$、填充至 $L_{\max}$ 的批次张量，二元掩码 $m_t \in \{0, 1\}$ 满足 $\hat{y} = \frac{\sum_{t=1}^{L_{\max}} m_t v_t}{\max(\sum_{t=1}^{L_{\max}} m_t, 1)}$，保证 `batch=1` 与 `batch=N` 对同一索跨的归约偏差 $< 10^{-12}$。对数几率输入先截断至 $[-40.0, 40.0]$ 再计算稳定 Sigmoid 风险概率。

### 2.5 PSI 与 KS 分布漂移

对第 $i$ 个分箱（共 $B$ 箱），平滑后占比 $p_i = \frac{c_i + \epsilon}{N + B\epsilon}$（$\epsilon = 10^{-6}$）：

$$\text{PSI} = \sum_{i=1}^{B} (q_i - p_i) \ln\left(\frac{q_i}{p_i}\right)$$

当输入切片或正例标签集退化时，显式返回状态码 `EMPTY_PREDICTIONS`、`EMPTY_RELEVANT_SET` 或 `ALL_NEGATIVE_BUCKET`。

### 2.6 重连连续确认与告警闭锁

每股索维护相位状态机 `ONLINE -> OUTAGE -> RECONNECT_PENDING -> ONLINE`（坏数据超阈进入 `ISOLATED`）。断连帧（`OFFLINE`/`DISCONNECTED`/`STALE`/`TIMEOUT` 等）进入 `OUTAGE`；首个健康帧转入 `RECONNECT_PENDING` 并记录重连跃变 $|\Delta T_{\text{margin}}| > $ `reconnect_jump_c`。处于 `RECONNECT_PENDING` 的索股必须连续积累 `confirm_frames`（默认 3）帧且相邻帧露点裕度差 $\le$ `stability_tolerance_c`（默认 $0.8^\circ\text{C}$）方可回到 `ONLINE`；任何超差帧重启确认窗口。仅 `ONLINE` 索股允许触发锈蚀告警（`dewpoint_margin_c` $\le$ `alarm_margin_c`）；未确认索股的越限帧输出 `alarm_state=SUPPRESSED` 与 `suppress_reason=PENDING_CONFIRMATION`，断连兜底帧输出 `OUTAGE_FALLBACK`。全桥告警要求已确认告警索股数 $\ge$ `bridge_alarm_quorum`（默认 2）。

### 2.7 断连兜底边界裁定

断连时长 $e = t_{\text{now}} - t_{\text{outage\_since}}$，宽限窗 $g$ 由系统裁定：

$$g = \text{clamp}\big(g_{\text{base}} \cdot f,\; g_{\min},\; g_{\max}\big), \quad f = \begin{cases} f_{\text{windward}} & \text{迎风索且最后裕度} \le \text{condensation\_margin\_c} \\ f_{\text{leeward}} & \text{背风索且凝露风险} \\ 1 & \text{否则} \end{cases}$$

$e < g$ 且存在最后健康值时输出 `HOLD_LAST_AND_WAIT`（置信度随 $e/g$ 衰减）；$e \ge g$ 时优先 `PEER_INTERPOLATE`（迎风索仅取迎风健康邻跨，按跨桩号倒数距离加权，同 §2.3）；无健康邻跨时方回退 `TOWER_BASELINE`。$g$ 恒有上界 `max_grace_sec`，系统不死等探头，也不用桥塔均线抹平迎风索凝露。

### 2.8 掉电续算与检查点

检查点持久化每股索游标（`expected_seq`、相位、最后健康载荷、乱序缓冲）、四通道 Welford 累加器原始状态、计数器与特征单链头哈希。采集箱重启后恢复检查点并重放遥测流：`seq < expected_seq` 的帧按重复抑制（不重发），每股索发射序号严格单调（不错位），仅检查点之后的尾部帧进入全量重算。续算总耗时不得超过原单趟基线、峰值内存不得增长；恢复报告输出 `frame_exact_match`、`within_time_baseline`、`within_memory_baseline` 三项判定。检查点 `config_hash` 与当前契约不一致时拒绝恢复。

### 2.9 监测特征单与核验

特征单行哈希链 `row_hash = sha256(prev_row_hash + "|" + canonical(row_body))`，表尾 `sheet_digest = sha256(canonical(header + strand_summary + footer_core))`。核验器依次检查：行序号连续、行哈希链完整、每股索 `frame_seq` 严格递增（重发/错位检测）、表尾计数与 `sheet_digest` 一致。任何篡改、重发或错位均返回 `valid=false` 及首个断点 `broken_row_seq`。

## 3. 持久化与原子写入契约

- **数据库引擎**：SQLite 3 (`journal_mode=WAL`, `synchronous=NORMAL`, `busy_timeout=3000`)。
- **乐观锁**：所有契约更新使用 `BEGIN IMMEDIATE` 事务并校验 `WHERE contract_id = ? AND version = ?`，并发修改未命中行时回滚并抛出冲突错误。
- **只读降级**：若连接或路径创建触发 `OSError` / `NotADirectoryError`，自动加载默认契约 JSON 快照并以只读模式服务。
- **审计账本**：SHA-256 哈希链 `entry_hash = sha256(prev_hash + "|" + canonical_payload)`；导出文件先写入同目录临时文件并调用 `os.fsync` 后执行 `os.replace`。

## 4. HTTP JSON API 列表

| 方法 | 路径 | 用途 |
| --- | --- | --- |
| `GET` | `/healthz` | 健康探针，返回存储模式、激活契约版本与 `config_hash` |
| `GET` | `/routes` | 返回服务注册的所有路由与方法 |
| `GET` | `/api/bridge/contracts` | 列出所有特征契约记录及当前激活项 |
| `POST` | `/api/bridge/contracts/upgrade` | 提交升版参数并校验乐观锁，广播缓存失效 |
| `POST` | `/api/bridge/contracts/rollback` | 回滚到指定历史版本号并刷新下游缓存 |
| `POST` | `/api/bridge/features/assemble` | 执行混合 v1/v2 遥测流端到端清洗、兜底与批装配 |
| `GET` | `/api/bridge/audit` | 返回最新特征血缘审计记录与 SHA-256 链核验结果 |
| `POST` | `/api/bridge/drift` | 计算基线与实时除湿帧的 PSI/KS 漂移与降级覆盖率 |
| `POST` | `/api/bridge/recovery/report` | 执行掉电续算一致性核验并返回可核对监测特征单 |
