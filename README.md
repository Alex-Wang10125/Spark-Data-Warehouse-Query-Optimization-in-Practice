# Spark 数仓查询优化实战

基于 PySpark + Delta Lake 的本地数仓性能优化项目，模拟真实电商场景下的四大核心性能瓶颈，产出可量化的优化成果。

## 环境

| 项目 | 配置 |
|---|---|
| OS | Ubuntu Linux (虚拟机) |
| CPU | 6 核 |
| RAM | 7.2 GB |
| Disk | 56 GB |
| Python | 3.14.4 |
| PySpark | 4.1.1 |
| Delta Lake | 4.2.0 (delta-spark_2.13) |
| Java | OpenJDK 17 |

## 项目结构

```
Spark/
├── config/
│   └── spark_config.py          # SparkSession 工厂函数 + Delta Lake 配置
├── scripts/
│   ├── 01_generate_data.py      # 生成 5 张维度表
│   ├── 02_generate_orders.py    # 生成 10M 行订单事实表（含倾斜和脏数据）
│   ├── 02_build_warehouse.py    # ETL 清洗 + 构建 ODS 层
│   ├── 03_module_skew.py        # 模块1: 数据倾斜处理
│   ├── 04_module_join.py        # 模块2: Join 策略调优
│   ├── 05_module_plan.py        # 模块3: 执行计划优化
│   └── 06_module_smallfiles.py  # 模块4: 小文件治理
├── utils/
│   ├── benchmark.py             # 性能基准计时工具
│   └── helpers.py               # 通用辅助函数
├── output/
│   └── optimization_report.md   # 总体优化报告
├── PRD.md                       # 产品需求文档
├── ARCHITECTURE.md              # 技术架构文档
├── TECHNICAL_DESIGN.md          # 技术实现文档
├── TASKS.md                     # 任务拆分清单
├── README.md                    # 本文件
└── README_EN.md                 # English version
```

## 数据模型

```
ods_orders (事实表, 1000 万行)
  ├── FK customer_id → dim_customer (50 万)
  ├── FK product_id  → dim_product  (10 万)
  ├── FK seller_id   → dim_seller   (2000)
  ├── FK category_id → dim_category (6)
  └── FK order_date  → dim_date     (1096)
```

## 四大优化模块

### 模块 1: 数据倾斜处理

**问题**: customer_id 分布严重不均，Top 5 客户占 38% 订单量。

**方案**: AQE skewJoin 自动拆分倾斜分区 + Broadcast Hash Join 消除 Shuffle。

**成果**: Broadcast Join 1.29x 提升，AQE skewJoin 在多节点集群预期收益更大。

```bash
python scripts/03_module_skew.py
```

### 模块 2: Join 策略调优

**问题**: orders JOIN dim_customer 默认 SortMergeJoin 产生大量 Shuffle。

**方案**: 启用 Broadcast Hash Join（dim_customer 仅 35MB，远低于阈值）。

**成果**: 1.59x 提升，Exchange 节点减半（4→2），Shuffle 消除。

```bash
python scripts/04_module_join.py
```

### 模块 3: 执行计划优化

**问题**: `WHERE YEAR(order_date) = 2025` 函数包裹导致谓词下推失效，全表扫描。

**方案**: 改写为 `WHERE order_date >= '2025-01-01' AND order_date < '2026-01-01'`。

**成果**: 1.49x 提升，PushedFilters 从空变为有效，扫描量减少 67%。

```bash
python scripts/05_module_plan.py
```

### 模块 4: 小文件治理

**问题**: 多分区写入产生大量小文件，Task 调度开销大。

**方案**: Delta Lake `OPTIMIZE` 合并小文件 + 读端 `maxPartitionBytes` 调优。

**成果**: Compaction 1.65x 提升 + 读端调优 1.95x 综合提升，文件数减少 99%+。

```bash
python scripts/06_module_smallfiles.py
```

## 快速启动

### 1. 初始化 Python 环境

```bash
python -m venv agent_env
source agent_env/bin/activate
pip install pyspark==4.1.1 delta-spark==4.2.0
```

### 2. 按顺序执行脚本

```bash
# Phase 2: 数据生产
python scripts/01_generate_data.py    # 维度表
python scripts/02_generate_orders.py  # 事实表 (10M 行)
python scripts/02_build_warehouse.py  # ETL 清洗

# Phase 4: 优化模块（可独立运行）
python scripts/03_module_skew.py      # 数据倾斜
python scripts/04_module_join.py      # Join 策略
python scripts/05_module_plan.py      # 执行计划
python scripts/06_module_smallfiles.py # 小文件治理
```

### 3. 查看优化报告

优化完成后，完整对比报告位于 `output/optimization_report.md`。

## 优化结果总览

| 模块 | 优化手段 | 提升倍数 |
|---|---|---|
| 数据倾斜 | AQE skewJoin / Broadcast Join | 1.07x / 1.29x |
| Join 策略 | Broadcast Hash Join | 1.59x |
| 执行计划 | 谓词下推修复 | 1.49x |
| 小文件治理 | Delta OPTIMIZE + 读端调优 | 1.65x / 1.95x |

## 关键技术点

- **Spark 配置**: `spark.local.dir` 必须指向真实磁盘，避免 tmpfs Shuffle 溢出
- **Delta Lake**: `DESCRIBE DETAIL` 诊断表元数据，`OPTIMIZE` 一键 Compaction
- **随机数生成**: `_cumulative_when()` 必须先 `.withColumn()` 物化随机列，避免 Catalyst 生成独立 Rand 节点
- **单节点 vs 集群**: Broadcast Join、谓词下推、Compaction 在单节点即有明显收益；AQE skewJoin 需多节点验证

## License

MIT
