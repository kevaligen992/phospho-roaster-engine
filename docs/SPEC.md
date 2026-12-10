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
- `bed_batches`：以 `idempotency_key` 为主键，记录归属 `epoch_id`、床层列表、状态（`COMMITTED` / `RETRACTED` / `ROLLED_BACK`）、样本数、微单位累加器与摘要。
- `quarantine_events`：记录每次离群衰减或隔离事件对应的 `idempotency_key`、`epoch_id`、`bed_id`、`severity`、`attenuation`、`reason` 与状态（`ACTIVE` / `RETRACTED` / `ROLLED_BACK`）。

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
  "packets": []
}
```
响应：`200 OK` 返回 `PipelineBatchOutcome` 字典；若乐观锁冲突返回 `409 Conflict`；若参数非法返回 `400 Bad Request`。

### `GET /api/v1/roaster/epochs`
返回 `200 OK`，包含 `active_epoch`、`epochs` 与 `active_quarantine_events`。

### `POST /api/v1/roaster/retract`
请求体：`{"idempotency_key": "...", "expected_epoch": 2, "expected_revision": "..."}`。
响应：`200 OK` 返回撤回后的新纪元、剩余样本数与重算摘要；不存在返回 `404`，状态/版本冲突返回 `409`。

### `POST /api/v1/roaster/rollback`
请求体：`{"target_epoch_id": 1}`。
响应：`200 OK` 返回新激活纪元编号、新版本令牌、作废批次数与恢复后的模型参数；目标纪元不存在返回 `404`。

## 5. CLI 子命令契约

- `python3 -m phospho_roaster.cli demo`：输出包含样例提交、当前纪元、隔离事件与拓扑一致性的 JSON。
- `python3 -m phospho_roaster.cli bench --items N --batches B`：输出 `throughput_items_per_sec`、`p95_ms` 与 `peak_memory_kb`。
- `python3 -m phospho_roaster.cli fault-replay --items N`：输出拓扑一致性、五项故障回放与线性内存探针结果，全部通过返回退出码 `0`。
- `python3 -m phospho_roaster.cli serve --host HOST --port PORT --db-path PATH`：启动 HTTP 服务。
