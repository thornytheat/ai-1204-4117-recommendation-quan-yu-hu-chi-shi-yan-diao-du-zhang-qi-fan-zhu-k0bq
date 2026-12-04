> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# mutex_holdout_guard

电商推荐全域互斥实验域调度、长期反转对照留白与指标跌穿熔断器（纯 Python 3.11 标准库后端，CLI + HTTP JSON API）。

## 业务定位

- **领域**：AI/ML - 搜索与推荐
- **核心业务对象**：全域互斥流量槽位配置与实验护栏指标流
- **核心交付产出**：严格互斥的 10,000 桶流量分配快照与指标熔断止损单

系统面向推荐召回、精排与搜索相关性等高并发流量域，将 10,000 个哈希流量桶划分为不可侵犯的长期反转对照留白区间（`longterm_holdout`）、严格互斥的在线实验槽位（`active`）以及可即时回收的备用池（`reserve`）。当序贯监测检测到核心护栏指标（如单次曝光 GMV、下单转化率、P99 延迟）连续跌穿阈值时，自动签发止损单并回收故障实验槽位，同时通过 SQLite WAL 乐观并发快照与哈希链审计账本确保全流程守恒可追溯。

## 架构概览

| 模块编号 | 子包目录 | 职责 |
|---|---|---|
| M1 | `src/mutex_holdout_guard/domain_slot_allocator/` | 10,000 桶最大余数整型守恒分配、半开区间切分与槽位回收 |
| M2 | `src/mutex_holdout_guard/mutex_conflict_checker/` | 扫描线半开区间重叠检测、留白区侵入拦截与冻结/优先级仲裁 |
| M3 | `src/mutex_holdout_guard/longterm_holdout_pool/` | 长期反转对照人群粘性分桶与事件时间泄漏屏障 |
| M4 | `src/mutex_holdout_guard/guardrail_metric_agg/` | Welford 数值稳定方差聚合、Chan 分片合并与空组/零转化安全统计 |
| M5 | `src/mutex_holdout_guard/traffic_snapshot_store/` | SQLite WAL 乐观并发快照仓与配置哈希路由缓存失效 |
| M6 | `src/mutex_holdout_guard/breach_tripwire/` | O'Brien-Fleming 序贯跌穿判定、止损单落库与自动回收槽位 |
| M7 | `src/mutex_holdout_guard/holdout_audit_report/` | 跨模块桶守恒对账、留白历史校验与 SHA-256 哈希链审计账本 |
| M8 | `src/mutex_holdout_guard/rollback_recovery/` | 误发布选择性撤回、撤回点恢复范围、幂等撤回单与并发发布冲突仲裁 |

## 运行方式

仅依赖 Python 3.11 标准库，无需安装任何第三方依赖包。

### 1. 运行单元测试

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
```

### 2. 运行 CLI 演示与异常退化校验

```bash
# 正常全链路演示：分配 -> 冲突检查 -> 留白基线 -> 指标跌穿熔断回收 -> 守恒审计
PYTHONPATH=src python3 -m mutex_holdout_guard.cli demo

# 异常与退化场景校验：重叠申请、过期快照写入、未来标签泄漏、大偏置方差、空组零转化、配置变更缓存失效
PYTHONPATH=src python3 -m mutex_holdout_guard.cli degraded
```

### 3. 启动标准库 HTTP JSON API

```bash
PYTHONPATH=src python3 -m mutex_holdout_guard.api --host 0.0.0.0 --port 8000
```

或通过容器编排启动（默认映射主机 `18217` 端口至容器 `8000` 端口）：

```bash
docker compose up --build
```

## HTTP API 端点

- `GET /healthz`：健康检查与 SQLite WAL 模式确认
- `GET /routes`：列出所有可用 JSON 路由
- `POST /api/slots/allocate`：按权重与留白范围分配 10,000 桶互斥槽位并提交快照
- `POST /api/guardrail/evaluate`：聚合护栏指标、执行序贯跌穿判定（支持 `auto_reclaim: true` 自动熔断）
- `POST /api/slots/reclaim`：显式回收指定实验槽位并写入止损单与新版本快照
- `POST /api/rollback/submit`：选择性撤回误发布实验（保留同批健康实验），按 `rollback_id` 幂等；`409` 并发发布冲突、`410` 晚到撤回过期
- `GET /api/rollback/orders`：查询撤回单及其生命周期状态（`executed` / `conflict` / `superseded` / `not_found`）
- `GET /api/audit?domain_id=home_feed_ranker`：跨模块桶守恒、留白完整性与哈希链账本对账报告
