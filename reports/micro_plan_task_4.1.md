# 微计划：Task 4.1 — 数据倾斜诊断 + GroupBy 倾斜优化

## 1. 任务简述
对 ods_orders 按 customer_id 做 GROUP BY 聚合，验证并量化数据倾斜程度（已知 Top 5 customer 占 ~38%），通过两阶段加盐聚合将 Task 耗时 max/median 从 >5x 降至 <2x。

## 2. 改动范围

### 新增文件
| 文件 | 用途 |
|---|---|
| `scripts/03_module_skew.py` | 数据倾斜诊断 + 优化前后对比脚本 |

### 安全边界
- 不修改 `stg_orders`、`ods_orders`、任何维度表
- 不修改 `config/spark_config.py`
- 不修改 `utils/` 下的任何文件

## 3. 预期结果

| 指标 | 优化前 | 优化后 |
|---|---|---|
| Task 耗时 max/median 比 | >5x | <2x |
| 总耗时 | 基准值 | 降低 >30% |
| Shuffle Read 分布 | 严重不均 | 显著改善 |
| 聚合结果 | 基准 | 与基准一致 |

## 4. 验证方法

### 验证步骤
1. **倾斜确认**: 采样 Top 10 customer 占比，确认 >35%
2. **基线运行**: 直接 GROUP BY customer_id，记录 Stage 指标和耗时
3. **加盐优化**: 两阶段聚合（salt_key → partial agg → final agg）
4. **结果对比**: 验证两阶段聚合结果与直接聚合一致，max/median < 2x

### 关键验证命令
- `df.groupBy("customer_id").agg(...)` — 基线
- 观察 Spark UI 或通过 `spark.time()` 测量耗时
- 对比两次聚合的输出行数和 total sum

## 5. 日志锚点
- `[TASK-LOG] 4.1.1 倾斜检测与量化 — 已完成`
- `[TASK-LOG] 4.1.2 基线GroupBy运行 — 已完成`
- `[TASK-LOG] 4.1.3 两阶段加盐聚合 — 已完成`
- `[TASK-LOG] 4.1.4 优化前后对比验证 — 已完成`

## 6. Skills 使用计划
- `数据倾斜处理`: 提供加盐打散两阶段聚合模板
