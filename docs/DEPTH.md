# 工程深度登记（DEPTH）

- 项目名称：`mutex_holdout_guard`（电商推荐全域互斥实验域调度、长期反转对照留白与指标跌穿熔断器）
- 领域：AI/ML - 搜索与推荐
- 运行形态：纯后端（CLI + Python 3.11 标准库 HTTP JSON API，零第三方依赖）
- 持久化：SQLite WAL 事务账本与原子 JSON 快照清单

## 功能模块

| 编号 | 模块子包 | 职责说明 | 核心源码 | 独立测试 |
|---|---|---|---|---|
| M1 | `domain_slot_allocator` | 10,000 桶最大余数整型守恒分配、半开区间切分与槽位回收 | `src/mutex_holdout_guard/domain_slot_allocator/bucket_apportioner.py` `src/mutex_holdout_guard/domain_slot_allocator/service.py` | `tests/test_domain_slot_allocator.py` |
| M2 | `mutex_conflict_checker` | 扫描线半开区间重叠检测、留白区侵入拦截与冻结/优先级仲裁 | `src/mutex_holdout_guard/mutex_conflict_checker/interval_arbiter.py` `src/mutex_holdout_guard/mutex_conflict_checker/service.py` | `tests/test_mutex_conflict_checker.py` |
| M3 | `longterm_holdout_pool` | 长期反转对照人群粘性分桶、隔离核验与事件时间泄漏屏障 | `src/mutex_holdout_guard/longterm_holdout_pool/cohort_isolator.py` `src/mutex_holdout_guard/longterm_holdout_pool/service.py` | `tests/test_longterm_holdout_pool.py` |
| M4 | `guardrail_metric_agg` | Welford 数值稳定方差聚合、Chan 分片合并与空组/零转化安全统计 | `src/mutex_holdout_guard/guardrail_metric_agg/welford_aggregator.py` `src/mutex_holdout_guard/guardrail_metric_agg/service.py` | `tests/test_guardrail_metric_agg.py` |
| M5 | `traffic_snapshot_store` | SQLite WAL 乐观并发快照版本管理与配置哈希路由缓存失效 | `src/mutex_holdout_guard/traffic_snapshot_store/snapshot_registry.py` `src/mutex_holdout_guard/traffic_snapshot_store/service.py` | `tests/test_traffic_snapshot_store.py` |
| M6 | `breach_tripwire` | O'Brien-Fleming 序贯跌穿判定、止损单落库与自动回收槽位 | `src/mutex_holdout_guard/breach_tripwire/sequential_detector.py` `src/mutex_holdout_guard/breach_tripwire/service.py` | `tests/test_breach_tripwire.py` |
| M7 | `holdout_audit_report` | 跨模块桶守恒对账、留白历史不可变校验与 SHA-256 哈希链审计账本 | `src/mutex_holdout_guard/holdout_audit_report/conservation_reconciler.py` `src/mutex_holdout_guard/holdout_audit_report/service.py` | `tests/test_holdout_audit_report.py` |
| M8 | `rollback_recovery` | 误发布选择性撤回、撤回点恢复范围、幂等撤回单与并发发布冲突仲裁 | `src/mutex_holdout_guard/rollback_recovery/recovery_planner.py` `src/mutex_holdout_guard/rollback_recovery/rollback_registry.py` `src/mutex_holdout_guard/rollback_recovery/service.py` | `tests/test_rollback_recovery.py` |

## 深度登记表（TRAP 映射）

| 陷阱编号 | 类别 | 工程与算法风险描述 | 处理位置 | 验证测试 |
|---|---|---|---|---|
| TRAP-23 | 通用边界 | 半开桶区间 `[start, end)` 边界与扫描线交集判定，避免相邻槽位共享端点误判重叠或差一越界 | `src/mutex_holdout_guard/domain_slot_allocator/bucket_apportioner.py:102` `src/mutex_holdout_guard/mutex_conflict_checker/interval_arbiter.py:12` | `tests/test_domain_slot_allocator.py::TestDomainSlotAllocator::test_half_open_intervals_adjacent_without_overlap_trap23` `tests/test_mutex_conflict_checker.py::TestMutexConflictChecker::test_touching_half_open_claims_have_no_conflict_trap23` |
| TRAP-24 | 通用守恒 | 10,000 桶最大余数（Hamilton）整型分配守恒，防止浮点权重取整漂移导致总桶数缺口或溢出 | `src/mutex_holdout_guard/domain_slot_allocator/bucket_apportioner.py:23` | `tests/test_domain_slot_allocator.py::TestDomainSlotAllocator::test_largest_remainder_exact_integer_conservation_trap24` `tests/test_domain_slot_allocator.py::TestDomainSlotAllocator::test_partial_fill_ratio_preserves_reserve_conservation_trap24` |
| TRAP-26 | 通用并发 | SQLite WAL 快照乐观并发版本号校验，原子拒绝基于过期 `expected_version` 的并发覆写 | `src/mutex_holdout_guard/traffic_snapshot_store/snapshot_registry.py:94` | `tests/test_traffic_snapshot_store.py::TestTrafficSnapshotStore::test_optimistic_concurrency_rejects_stale_expected_version_trap26` `tests/test_traffic_snapshot_store.py::TestTrafficSnapshotStore::test_initial_commit_rejects_nonzero_expected_version_trap26` |
| TRAP-32 | AI/ML 数值稳定 | Welford 在线方差递推与 Chan 并行分片合并，防止大偏置收入/延迟指标发生灾难性抵消或负方差 | `src/mutex_holdout_guard/guardrail_metric_agg/welford_aggregator.py:20` `src/mutex_holdout_guard/guardrail_metric_agg/welford_aggregator.py:46` | `tests/test_guardrail_metric_agg.py::TestGuardrailMetricAgg::test_welford_huge_offset_prevents_catastrophic_cancellation_trap32` `tests/test_guardrail_metric_agg.py::TestGuardrailMetricAgg::test_chan_parallel_shard_merge_matches_single_pass_trap32` |
| TRAP-42 | AI/ML 泄漏防护 | 长期反转留白人群事件时间与特征时间截止屏障，阻断决策后未来标签渗入基线校准 | `src/mutex_holdout_guard/longterm_holdout_pool/cohort_isolator.py:48` | `tests/test_longterm_holdout_pool.py::TestLongtermHoldoutPool::test_temporal_barrier_strips_future_events_and_features_trap42` `tests/test_longterm_holdout_pool.py::TestLongtermHoldoutPool::test_cohort_baseline_excludes_leaked_outliers_trap42` |
| TRAP-43 | AI/ML 退化保护 | 空实验组、全零对照基线与零转化护栏安全降级计算（Wilson 区间与显式状态），杜绝除零与 NaN/Inf 扩散 | `src/mutex_holdout_guard/guardrail_metric_agg/welford_aggregator.py:117` | `tests/test_guardrail_metric_agg.py::TestGuardrailMetricAgg::test_empty_arm_comparison_returns_finite_insufficient_data_trap43` `tests/test_guardrail_metric_agg.py::TestGuardrailMetricAgg::test_zero_conversion_and_zero_baseline_remain_nan_free_trap43` |
| TRAP-54 | AI/ML 缓存一致 | 路由查找表采用 `(domain_id, version, config_hash)` 双键缓存，策略配置变更或熔断提交新快照时即时失效重建 | `src/mutex_holdout_guard/traffic_snapshot_store/snapshot_registry.py:34` | `tests/test_traffic_snapshot_store.py::TestTrafficSnapshotStore::test_config_hash_change_invalidates_routing_cache_trap54` `tests/test_traffic_snapshot_store.py::TestTrafficSnapshotStore::test_new_snapshot_commit_invalidates_prior_routing_cache_trap54` |
| TRAP-61 | 通用撤回一致性 | 误发布撤回必须选择性移除问题实验并保留同批健康实验，且不得复活撤回点之后已生效的止损/发布；晚到撤回落 `superseded`（410），禁止用旧值覆盖新生效分流 | `src/mutex_holdout_guard/rollback_recovery/recovery_planner.py:30` `src/mutex_holdout_guard/rollback_recovery/service.py:62` | `tests/test_rollback_recovery.py::TestRollbackRecovery::test_selective_rollback_removes_only_erroneous_experiment` `tests/test_rollback_recovery.py::TestRollbackRecovery::test_full_version_restore_is_not_used_healthy_siblings_survive` `tests/test_rollback_recovery.py::TestRollbackRecovery::test_rollback_preserves_stop_loss_reclamation_after_anchor` |
| TRAP-62 | 通用并发幂等 | 撤回单 `(domain_id, rollback_id)` 幂等只生效一次；登记后并发发布导致版本漂移或乐观锁丢失时停留 `conflict`（409），终态不可逆且绝不把新分流改回旧值 | `src/mutex_holdout_guard/rollback_recovery/rollback_registry.py:96` `src/mutex_holdout_guard/rollback_recovery/service.py:145` | `tests/test_rollback_recovery.py::TestRollbackRecovery::test_same_rollback_id_is_idempotent_and_applies_once` `tests/test_rollback_recovery.py::TestRollbackRecovery::test_concurrent_publish_parks_rollback_in_conflict` `tests/test_rollback_recovery.py::TestRollbackRecovery::test_optimistic_lock_loss_inside_execution_parks_conflict` |
