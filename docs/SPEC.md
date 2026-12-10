# Phospho Roaster 数据契约与接口规范

## 1. 烟气与进料数据包（`FluePacket`）

| 字段 | 类型 | 说明 | 约束 |
| --- | --- | --- | --- |
| `bed_id` | `string` | 沸腾炉床层标识（如 `FB-NORTH-01`） | 非空字符串 |
| `sensor_slot` | `string` | 传感器测点槽位（如 `S01`） | 默认 `S01` |
| `observed_ts_ms` | `int` | 采样观测毫秒时间戳 | 须满足 `cutoff - lookback <= ts <= cutoff` |
| `packet_seq` | `int` | 测点序列号 | 参与规范主键排序 |
| `so2_kpa` | `float` | 二氧化硫分压（kPa） | 有限非负实数 |
| `o2_kpa` | `float` | 氧气分压（kPa） | 有限非负实数 |
| `bed_temp_c` | `float` | 床层焙烧温度（℃） | 默认有效范围 `[200.0, 1600.0]` |
| `feed_tph` | `float` | 磷石膏进料速率（t/h） | 有限非负实数 |
| `dust_mg_nm3` | `float` | 烟气粉尘浓度（mg/Nm3） | 用于粉尘突增衰减/隔离 |
| `conversion_ratio` | `float` | 实测硫转化率（0..1） | 有限非负实数 |
| `mask_weight` | `float` | 有效样本权重 | `<= 1e-9` 时按掩码隔离 |
| `purge_flag` | `bool` | 是否处于炉膛吹扫周期 | `true` 时零贡献隔离 |
| `is_padding` | `bool` | 是否为批对齐填充包 | `true` 时零贡献隔离 |

## 2. 精确微单位账本（`MicroUnitAccumulator`）

所有一阶加权和按 `MICRO_UNIT_SCALE = 1_000_000_000` 量化为 Python 任意精度整数；温度与 SO2 围绕参考基点的加权二阶偏差按 `QUADRATIC_MICRO_SCALE = 1_000_000` 量化。规范摘要为对排序后的全局累加器与各床层分片累加器 JSON 计算的 SHA-256 前 24 位十六进制串。

## 3. SQLite WAL 表结构

- `roast_rule_epochs`：记录纪元编号 `epoch_id`、唯一 `revision_token`、激活标识 `is_active`、已提交批数、活动样本数、规范摘要、序列化参数向量与全局微单位累加器。
- `bed_batches`：以 `idempotency_key` 为主键，记录归属 `epoch_id`、床层列表、状态（`COMMITTED` / `RETRACTED` / `ROLLED_BACK`）、样本数、微单位累加器与摘要；另存 `content_digest`（批次内容指纹）与 `receipt_digest`（提交时签发的回执摘要，保证重试回执与入库版本一致）。
- `quarantine_events`：记录每次离群衰减或隔离事件对应的 `idempotency_key`、`epoch_id`、`bed_id`、`severity`、`attenuation`、`reason` 与状态（`ACTIVE` / `RETRACTED` / `ROLLED_BACK`）。
- `dedup_points`：以规范测点键 `point_key`（`bed_id|sensor_slot|observed_ts_ms|packet_seq`）为主键，记录测点内容摘要 `point_digest` 与归属批次 `idempotency_key`，用于跨批重叠测点防重。
- `dedup_bed_spans`：以 `(idempotency_key, bed_id)` 为主键，记录该批次为各床层注册测点的实际观测时间区间 `[min_ts_ms, max_ts_ms]`，用于窗口重叠风险判定。
- `dedup_audits`：持久化每次提交的防重裁决核查单（`strategy`、`report_json`）。

## 3.1 批次内容指纹与防重裁决（`roast_dedup_arbiter`）

- **批次内容指纹**：对提交的全部原始数据包逐一计算规范 JSON 的 SHA-256 前 24 位十六进制摘要，排序后连同包数量再次摘要得到 `content_digest`；与到达顺序无关，同内容重试指纹相同。
- **同号同内容重试**：指纹一致时直接返回入库时的原回执（`duplicate=true`），账本、纪元与模型状态零变更，核查单 `verdict=IDEMPOTENT_REPLAY`。
- **同号改值重传**：指纹不一致时抛出 `BatchContentConflictError`（HTTP `409 batch_content_conflict`），`detail` 携带相对该批已注册测点集的精确差异：`added_points` / `removed_points` / `modified_points`（含计数与截断标记），新读数不会被静默丢弃或覆盖；修正流程为先撤回原批再以新批次号重传。
- **跨批重叠测点防重**：`FULL_HISTORY` 策略下逐测点核对注册表：内容一致的重复测点丢弃（`DUPLICATE_EXACT`，不双计）；同键不同值的测点按先入库为准丢弃并记为 `VALUE_CONFLICT` 写入核查单。
- **策略裁决**：按各床层实际注册测点时间区间判定重叠风险——无重叠时采用 `BATCH_KEY_ONLY`（仅核批次号，跳过测点查找，数学上与全历史等价）；存在重叠时采用 `FULL_HISTORY`（全历史测点防重）。调用方可经 `dedup_strategy` 强制指定，核查单记录 `forced=true`。两种策略都会注册新测点与时间区间，保证后续批次始终可被完整核查。
- **核查单（`dedup-audit/v1`）**：字段含 `verdict`、`strategy`、`strategy_rationale`、`forced`、`overlap_bed_ids`、各类测点计数、`lookups_performed`、`registry_size_before/after`、`registry_over_budget`、`dedup_elapsed_ms`、`content_digest`、`novel_set_digest`、有界重复/冲突测点清单与提交时刻结果快照；随提交事务原子落库，可经 HTTP 查询。
- **一致性维护**：撤回或回滚批次在同一事务内清除其 `dedup_points` 与 `dedup_bed_spans` 注册，保证撤回后重传可重新计数；核查单作为历史轨迹保留。

## 4. HTTP JSON API 契约

### `GET /healthz`
返回 `200 OK`：
```json
{
  "status": "ok",
  "service": "phospho_roaster",
  "active_epoch_id": 1,
  "active_revision_token": "rev-epoch-1"
}
```

### `GET /routes`
返回 `200 OK` 与全部注册端点清单 `routes`。

### `POST /api/v1/roaster/batches`
请求体：
```json
{
  "idempotency_key": "roast-north-001",
  "window_cutoff_ms": 1765280000000,
  "lookback_ms": 3600000,
  "expected_epoch": 1,
  "expected_revision": "rev-epoch-1",
  "dedup_strategy": "FULL_HISTORY",
  "packets": []
}
```
`dedup_strategy` 可省略；合法值为 `BATCH_KEY_ONLY` / `FULL_HISTORY`，缺省时由系统按窗口重叠风险裁决。
响应：`200 OK` 返回 `PipelineBatchOutcome` 字典（含 `dedup_strategy` 与 `dedup_audit` 核查单字段）；同号改值重传返回 `409` 与 `{"error": "batch_content_conflict", "detail": {...}}`；若乐观锁冲突返回 `409 Conflict`；若参数非法返回 `400 Bad Request`。

### `GET /api/v1/roaster/epochs`
返回 `200 OK`，包含 `active_epoch`、`epochs` 与 `active_quarantine_events`。

### `GET /api/v1/roaster/dedup/audits?limit=N`
返回 `200 OK`，包含 `registry`（注册测点数与预算）与按时间倒序的持久化核查单列表 `audits`。

### `POST /api/v1/roaster/retract`
请求体：`{"idempotency_key": "...", "expected_epoch": 2, "expected_revision": "..."}`。
响应：`200 OK` 返回撤回后的新纪元、剩余样本数与重算摘要；不存在返回 `404`，状态/版本冲突返回 `409`。

### `POST /api/v1/roaster/rollback`
请求体：`{"target_epoch_id": 1}`。
响应：`200 OK` 返回新激活纪元编号、新版本令牌、作废批次数与恢复后的模型参数；目标纪元不存在返回 `404`。

## 5. CLI 子命令契约

- `python3 -m phospho_roaster.cli demo`：输出包含样例提交、当前纪元、隔离事件、防重注册表规模与拓扑一致性的 JSON。
- `python3 -m phospho_roaster.cli bench --items N --batches B`：输出 `throughput_items_per_sec`、`p95_ms` 与 `peak_memory_kb`。
- `python3 -m phospho_roaster.cli fault-replay --items N`：输出拓扑一致性、五项故障回放与线性内存探针结果，全部通过返回退出码 `0`。
- `python3 -m phospho_roaster.cli dedup-replay --items N --overlap M --threads T --stress-batches S`：回放同号重试幂等、改值冲突精确报告、重叠窗不双计、分批/整批对齐、策略裁决、极端超温应力与高并发场景，输出核查单汇总 JSON，全部通过返回退出码 `0`。
- `python3 -m phospho_roaster.cli serve --host HOST --port PORT --db-path PATH`：启动 HTTP 服务。
