# 任务拆分清单

每个 Task 独立可测，编号按执行顺序。标记 [S] = 可调用 Skill 辅助。

---

## Phase 1: 基础设施

### Task 1.1 — 创建项目目录结构和配置文件
- **产出**: 完整的目录结构 + `config/spark_config.py` + `utils/helpers.py` + `utils/benchmark.py`
- **验收**: `get_spark_session()` 可成功创建 SparkSession，Delta Lake extension 生效
- **Skills**: 无

---

## Phase 2: 数据生产

### Task 2.1 [S] — 生成维度表数据
- **产出**: 5 张维度表写入 `data/warehouse/dim_*` (Delta 格式)
- **验收**: 行数校验、主键唯一性校验
- **Skills**: `Spark Stress Data Factory`（参考其倾斜分布生成策略）

### Task 2.2 [S] — 生成事实表 orders 数据（2000 万行）
- **产出**: `data/warehouse/stg_orders` (Delta 格式)
- **验收**: 
  - count = 20000000
  - customer_id Top 5 占比 >35%（倾斜验证）
  - shipping_city NULL 占比 ~15%
  - order_amount NULL 占比 ~5%
- **Skills**: `Spark Stress Data Factory`

### Task 2.3 — 数据质量验证
- **产出**: 数据质量报告
- **验收**: 所有内建问题的存在性确认
- **Skills**: 无

---

## Phase 3: 数仓构建

### Task 3.1 — ETL 清洗 + 构建 ODS 层
- **产出**: `ods_orders` + 维度表最终版本
- **验收**:
  - NULL 填充完成
  - 脏数据修正完成
  - 主键唯一性
- **Skills**: 无

---

## Phase 4: 优化模块

### Task 4.1 [S] — 模块1：数据倾斜诊断 + GroupBy 倾斜优化
- **产出**: `scripts/03_module_skew.py`（含优化前后对比）
- **验收**: GroupBy Task 耗时 max/median 从 >5x 降至 <2x
- **Skills**: `Spark 作业性能诊断` → `数据倾斜处理`

### Task 4.2 [S] — 模块1：Join 倾斜优化
- **产出**: 同上脚本的 Join 倾斜部分
- **验收**: 倾斜 Join Stage 各 Task 分布均匀化
- **Skills**: `数据倾斜处理`

### Task 4.3 [S] — 模块2：Join 策略诊断 + Broadcast 优化
- **产出**: `scripts/04_module_join.py`
- **验收**: SortMergeJoin → BroadcastJoin，Shuffle 量 >90% 降低
- **Skills**: `Spark 作业性能诊断` → `Join 策略调优`

### Task 4.4 [S] — 模块3：执行计划诊断 + 谓词下推优化
- **产出**: `scripts/05_module_plan.py`
- **验收**: PushedFilters 生效，扫描量 >50% 降低
- **Skills**: `Spark 作业性能诊断` → `执行计划优化`

### Task 4.5 [S] — 模块3：Shuffle 合并 + 分区裁剪优化
- **产出**: 同上脚本其余部分
- **验收**: Exchange 节点减少
- **Skills**: `执行计划优化`

### Task 4.6 [S] — 模块4：小文件检测 + Compaction
- **产出**: `scripts/06_module_smallfiles.py`
- **验收**: 文件数减少 >80%
- **Skills**: `小文件治理`

### Task 4.7 [S] — 模块4：读端/写端小文件优化
- **产出**: 同上脚本读端参数调优部分
- **验收**: 查询 Task 数降低 >80%
- **Skills**: `小文件治理`

---

## Phase 5: 汇总与归档

### Task 5.1 — 生成总体优化报告
- **产出**: `output/optimization_report.md`（含所有模块对比数据）
- **验收**: 4 个模块均有量化对比
- **Skills**: `Outcome Archiver`

### Task 5.2 — 构建 Git 仓库 + README
- **产出**: `.gitignore`, `README.md`（中文）, `README_EN.md`（英文）
- **验收**: `git log` 有完整的 commit 历史
- **Skills**: 无

### Task 5.3 — 最终归档
- **产出**: 完整项目结构归档
- **验收**: 所有脚本可通过 `spark-submit` 或直接运行
- **Skills**: `Outcome Archiver`

---

## 统计

| Phase | Task 数 | 预计耗时 |
|---|---|---|
| Phase 1 (基础设施) | 1 | 10 分钟 |
| Phase 2 (数据生产) | 3 | 15-20 分钟 |
| Phase 3 (数仓构建) | 1 | 5 分钟 |
| Phase 4 (优化模块) | 7 | 30-40 分钟 |
| Phase 5 (汇总归档) | 3 | 10 分钟 |
| **合计** | **15** | **~80 分钟** |
