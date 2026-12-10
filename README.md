> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# Phospho Roaster — 磷石膏沸腾炉焙烧硫转化率微批分片聚合与数值对齐引擎

`phospho_roaster` 面向多床层磷石膏沸腾炉焙烧产线，对来自多个沸腾床与烟气测点的 SO2 / O2 分压、床层温度、进料速率与粉尘浓度数据流执行严格因果窗口截断、吹扫/填充掩码隔离、偏移稳健标准化、整数微单位（`1e9`）可交换精确归约、微批梯度累积、粉尘突增离群床层隔离与 SQLite WAL 事务账本管理。

全项目仅依赖 Python 3.11 标准库，无需安装任何第三方包即可在本机直接测试与运行。

## 本地运行与探测

### 1. 运行全量单元测试

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
```

若本机已安装 `pytest`，也可直接运行：

```bash
pytest -q
```

### 2. CLI 诊断、基准测试与故障回放

```bash
# 运行样例多床层焙烧批次诊断（读取 sample_data/bed_run_north.json 与 bed_run_south.json）
PYTHONPATH=src python3 -m phospho_roaster.cli demo

# 微批吞吐、P95 延迟与峰值内存基准探测
PYTHONPATH=src python3 -m phospho_roaster.cli bench --items 400 --batches 20

# 多拓扑数值一致性（单条/微批/整批/乱序/多床分片/含掩码填充）与版本故障回放
PYTHONPATH=src python3 -m phospho_roaster.cli fault-replay --items 24

# 跨批防重裁决回放（同号重试/改值冲突/窗重叠/极端超温/高并发）并输出核查单
PYTHONPATH=src python3 -m phospho_roaster.cli dedup-replay --items 48 --overlap 10 --threads 4

# 启动标准库 HTTP 诊断与批提交服务
PYTHONPATH=src python3 -m phospho_roaster.cli serve --host 127.0.0.1 --port 8080
```

## 系统架构与独立业务模块

系统采用严格无环有向依赖（DAG）划分为 8 个物理隔离的领域子包（均位于 `src/phospho_roaster/`），跨模块仅通过公开契约与服务门面交互：

| 子包 | 职责 |
| --- | --- |
| `gypsum_feed_win` | 沸腾炉烟气与进料数据包接入、严格因果时间截止、吹扫/填充掩码零贡献隔离与确定性床层主键排序 |
| `sulfur_scale_align` | SO2/O2/床温/进料特征中心化标准化、大基准偏移抗抵消保护、零方差与空床防护、极端烟气尖峰稳健加权 |
| `fluidbed_reduce` | `1e9` 整数微单位精确可交换累加器、多床层分片规范归约、SHA-256 规范摘要与零漂移迟到分片撤回 |
| `kiln_weight_accum` | 硫转化率预测模型微批梯度精确累积、全局梯度范数裁剪、热步长衰减与版本令牌隔离 |
| `flue_outlier_fence` | 粉尘突增与离群床层衰减/隔离仲裁、极端异常分值防溢出归一化与过期策略版本拦截 |
| `roast_wal_vault` | SQLite WAL 持久化账本（`roast_rule_epochs`、`bed_batches`、`quarantine_events`、`dedup_points`、`dedup_bed_spans`、`dedup_audits`）、`BEGIN IMMEDIATE` 乐观锁、幂等批去重、迟到批撤回与纪元回滚 |
| `roast_dedup_arbiter` | 批次内容指纹幂等判定、改值重传精确冲突报告、跨批重叠测点级防重、仅核批次号/全历史测点双策略裁决与核查单签发 |
| `roast_equiv_probe` | 六拓扑数值等价验证器、多故障场景回放器、防重裁决回放器与基于 `tracemalloc` 的线性内存/延迟探测 |

顶层编排与接口位于 `pipeline.py`、`http_api.py` 与 `cli.py`。详细架构与数据契约见 `docs/DESIGN.md` 与 `docs/SPEC.md`。

## HTTP API 端点

服务基于标准库 `http.server.ThreadingHTTPServer` 实现：

- `GET /healthz`：健康状态与当前激活纪元/版本令牌
- `GET /routes`：查看已注册路由清单
- `POST /api/v1/roaster/batches`：提交沸腾床烟气微批，执行防重裁决、因果过滤、离群衰减、精确归约、梯度步进与 WAL 提交；同号同内容重试返回原回执，同号改值重传返回 `409 batch_content_conflict` 及精确测点差异
- `GET /api/v1/roaster/epochs`：查询当前激活纪元、历史纪元快照与生效中的床层隔离事件
- `POST /api/v1/roaster/retract`：按幂等键撤回迟到或受污染床层批次并无漂移重算活动账本（同步清除其防重注册测点）
- `POST /api/v1/roaster/rollback`：将焙烧规则回滚至目标历史纪元并签发新版本令牌隔离旧累加器
- `GET /api/v1/roaster/dedup/audits?limit=N`：查询持久化的跨批防重裁决核查单与注册表规模

## 后续阶段演进预留

当前版本聚焦单节点核心数值对齐与可回滚账本，以下扩展方向已预留清晰契约边界供二期开发：

1. **多窑炉跨车间分片同步**：在 `fluidbed_reduce` 整数微单位账本之上扩展跨窑炉增量快照同步与按车间分区汇总。
2. **分段非线性转化率校准器**：在 `kiln_weight_accum` 中保留特征映射与步进接口，二期可接入分段多项式或硫钙比交叉项回归权重。
3. **滚动滑动窗口自动归档**：在 `roast_wal_vault` 中扩展历史纪元冷备归档与按时间窗压缩清理策略。

## 容器化部署（可选）

如需在独立容器中启动 HTTP 服务（宿主机端口 `18421` 映射至容器 `8080`）：

```bash
docker compose up -d --build
```

停止并清理容器：

```bash
docker compose down
```
