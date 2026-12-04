# 技术契约规范（SPEC）

## 1. 数据模型与不变量

### 1.1 流量域与半开桶区间（`BucketRange`）

- 全域总桶数固定由配置 `total_buckets` 决定（默认 `10000`），合法桶编号集合为 `{0, 1, ..., total_buckets - 1}`。
- 所有区间（留白区间、实验槽位、备用池片段）均采用左闭右开半开表示 `[start, end)`：
  - 成员判定：`start <= bucket_id < end`；
  - 重叠判定：`max(s1, s2) < min(e1, e2)`；
  - 紧邻区间 `[500, 2000)` 与 `[2000, 4000)` 共享边界值 `2000`，重叠宽度为 `0`，严格互斥。
- 整型守恒不变量：任意已提交快照必须满足：
  - `holdout_range.width + sum(active_slots) + sum(reserve_ranges) == total_buckets`；
  - 所有区间按起点排序后从 `0` 连续覆盖至 `total_buckets`，既无重叠也无空洞。

### 1.2 长期反转对照留白（`HoldoutPolicy`）

- 留白分配仅由 `(hash_salt, cohort_epoch, user_id)` 经 SHA-256 截断取模确定，与任何实验状态或用户历史转化无关。
- 时间屏障规则：任何用于基线校准或人群汇总的观测事件必须满足 `event_ts <= cutoff_ts` 且（若提供）`feature_ts <= cutoff_ts`；超前事件被标记为未来泄漏并剥离（严格模式下抛出 `LeakageViolationError`）。

### 1.3 护栏指标与序贯熔断（`GuardrailComparison` / `StopLossOrder`）

- 连续指标采用 Welford 在线递推累积 `(count, mean, M2)`，分片合并采用 Chan 并行公式，确保大偏置数值（如 `1e9 + delta`）下样本方差非负且无精度塌陷。
- 二项转化率采用 Wilson 置信区间；当任意实验组样本为空、样本数低于阈值或对照组均值为 0 时，返回显式状态（`insufficient_data` / `zero_conversion` / `zero_baseline`），不触发除零异常或误熔断。
- 序贯边界遵循 O'Brien-Fleming 信息比例缩放：`z_crit(t) = base_z / sqrt(window_index / total_windows)`；仅当相对跌幅和统计显著性同时满足且连续命中窗口数达到 `consecutive_windows_to_trip` 时才签发止损单并回收槽位。

## 2. SQLite WAL 持久化表结构

| 表名 | 主键 | 关键字段与约束 |
|---|---|---|
| `domain_versions` | `domain_id` | `current_version`, `config_hash`, `updated_at`（乐观并发锁原子递增值） |
| `traffic_snapshots` | `(domain_id, version)` | `config_hash`, `total_buckets`, `holdout_start`, `holdout_end`, `allocations_json`, `reserve_ranges_json`, `reason`, `created_at` |
| `stop_loss_orders` | `order_id` | `domain_id`, `experiment_id`, `metric_name`, `severity`, `relative_drop`, `z_score`, `reclaimed_buckets`, `snapshot_version`, `status`, `created_at` |
| `audit_ledger` | `seq_id` | `domain_id`, `event_type`, `snapshot_version`, `holdout_buckets`, `active_buckets`, `reserve_buckets`, `conserved`, `payload_json`, `prev_hash`, `entry_hash`, `created_at` |

## 3. HTTP JSON API 契约

| 方法与路径 | 请求体 / 查询参数 | 成功响应 | 错误码 |
|---|---|---|---|
| `GET /healthz` | 无 | `200 {"status":"ok","journal_mode":"wal"}` | — |
| `GET /routes` | 无 | `200 {"routes":[...]}` | — |
| `POST /api/slots/allocate` | `domain_id`, `slot_requests[]`, 可选 `expected_version`, `fill_ratio` | `200 {"commit":...,"conflict_scan":...,"ledger_entry":...}` | `400` 参数非法；`404` 域不存在；`409` 版本冲突或互斥失败 |
| `POST /api/guardrail/evaluate` | `domain_id`, `experiment_id`, `metric_name`, `control`, `treatment`, 可选 `auto_reclaim` | `200 {"comparison":...,"evaluation"|"reclaim_execution":...}` | `400` 参数缺失；`404` 域不存在 |
| `POST /api/slots/reclaim` | `domain_id`, `experiment_id`, 可选 `metric_name` | `200 ReclaimExecutionReport` | `400` 域尚无快照或参数缺失 |
| `GET /api/audit` | 查询参数 `domain_id` | `200 DomainAuditReport` | `400` 域尚无快照记录 |

## 4. 模块依赖拓扑（有向无环图）

- `domain_slot_allocator` -> 无兄弟模块依赖
- `guardrail_metric_agg` -> 无兄弟模块依赖
- `mutex_conflict_checker` -> `domain_slot_allocator.contracts`
- `longterm_holdout_pool` -> `domain_slot_allocator.contracts`
- `traffic_snapshot_store` -> `domain_slot_allocator.contracts`
- `breach_tripwire` -> `domain_slot_allocator.{contracts,service}`, `longterm_holdout_pool.contracts`, `guardrail_metric_agg.contracts`, `traffic_snapshot_store.service`
- `holdout_audit_report` -> `domain_slot_allocator.contracts`, `longterm_holdout_pool.contracts`, `traffic_snapshot_store.{contracts,service}`, `breach_tripwire.contracts`

所有跨模块调用均严格经由公开 `contracts` / `service` 门面，禁止穿透兄弟模块私有算法实现文件。
