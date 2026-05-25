# 技术架构链路梳理

## 1. 整体技术栈

```
┌─────────────────────────────────────────────────────┐
│                  PySpark 4.1.2                       │
│  (local[*] 模式，Driver+Executor 共用 6核/7.2GB)     │
├─────────────────────────────────────────────────────┤
│  Delta Lake 存储层                                   │
│  ├── 事实表 orders (2000万行)                        │
│  └── 维度表 dim_*  (5张)                             │
├─────────────────────────────────────────────────────┤
│  Python 脚本层                                       │
│  ├── data_generator.py     数据生成                  │
│  ├── data_warehouse.py     数仓构建 + ETL             │
│  ├── module_skew.py        模块1: 数据倾斜            │
│  ├── module_join.py        模块2: Join策略            │
│  ├── module_plan.py        模块3: 执行计划            │
│  └── module_smallfiles.py  模块4: 小文件治理          │
└─────────────────────────────────────────────────────┘
```

## 2. Spark 配置方案

```python
# 基础配置
spark = SparkSession.builder \
    .appName("SparkOptimization") \
    .master("local[*]") \
    .config("spark.driver.memory", "3g") \
    .config("spark.executor.memory", "4g") \
    .config("spark.sql.shuffle.partitions", "200") \
    .config("spark.sql.adaptive.enabled", "true") \
    .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
    .config("spark.sql.adaptive.skewJoin.enabled", "true") \
    .config("spark.sql.adaptive.localShuffleReader.enabled", "true") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .getOrCreate()
```

## 3. 数据生成策略

### 3.1 数据规模计算

| 表 | 行数 | 估算大小 | 生成时间估算 |
|---|---|---|---|
| orders | 2000 万 | ~1.2 GB (Parquet 压缩后) | 3-5 分钟 |
| dim_customer | 50 万 | ~15 MB | <30 秒 |
| dim_product | 10 万 | ~5 MB | <10 秒 |
| dim_seller | 2000 | <1 MB | <1 秒 |
| dim_category | 6 | <1 KB | 即时 |
| dim_date | 1096 | <100 KB | 即时 |

### 3.2 倾斜分布设计

使用 **Zipf 分布** 生成倾斜键：

```
customer_id → Zipf(alpha=2.5) → Top 5 用户占 40%
                           Top 100 用户占 70%

category_id → 自定义概率分布:
  电子产品: 50%, 服装: 20%, 食品: 15%, 家居: 8%, 运动: 5%, 图书: 2%

shipping_city → NULL: 15%, 北上广深: 各 15% (共 60%), 其余 25%

order_amount → NULL: 5%, 其余服从 LogNormal 分布 (μ=4.5, σ=1.2)
```

## 4. 数仓分层

```
stg_orders    (Raw/Staging — 原始数据，含脏数据)
  │
  ▼ ETL (清洗 + 去重 + NULL 填充 + 类型修正)
ods_orders    (Operational Data Store — 清洗后)
  │
  ▼ 直接用于分析查询（本项目不设 DWD/DWS/ADS 层以降低复杂度）
```

维度表直接加载为 `dim_*`，不做额外变换。

## 5. 模块优化链路图

```
[Spark 作业性能诊断 Skill] ← 入口：检测瓶颈
      │
      ├── 倾斜检测 → [数据倾斜处理 Skill] → 模块1
      ├── Join 分析 → [Join 策略调优 Skill] → 模块2
      ├── 计划分析 → [执行计划优化 Skill] → 模块3
      └── 文件检测 → [小文件治理 Skill] → 模块4
```

## 6. 项目目录结构

```
/home/alex/Projects_A/Spark/
├── PRD.md                    # 完整 PRD
├── ARCHITECTURE.md           # 本文件
├── README.md                 # 中文说明（步骤7）
├── README_EN.md              # 英文说明（步骤7）
├── config/
│   └── spark_config.py       # Spark 配置常量
├── scripts/
│   ├── 01_generate_data.py   # 数据生成
│   ├── 02_build_warehouse.py # 数仓构建
│   ├── 03_module_skew.py     # 数据倾斜优化
│   ├── 04_module_join.py     # Join 策略优化
│   ├── 05_module_plan.py     # 执行计划优化
│   └── 06_module_smallfiles.py # 小文件治理
├── data/
│   ├── raw/                  # 原始 CSV/Parquet
│   └── warehouse/            # Delta Lake 表
├── output/                   # 优化报告输出
└── utils/
    ├── benchmark.py          # 性能基准工具
    └── helpers.py            # 通用工具函数
```

## 7. 关键依赖

| 包 | 版本 | 用途 |
|---|---|---|
| pyspark | 4.1.2 | 核心计算引擎 |
| delta-spark | latest | Delta Lake 存储格式 |
| numpy | (内置) | 随机数生成 |
| pandas | (可选) | 结果展示 |

## 8. 风险与回滚策略

| 风险 | 等级 | 缓解措施 |
|---|---|---|
| 2000 万行数据 OOM | 中 | Spark UI 监控，必要时降为 1000 万 + repartition 优化 |
| Delta Lake 版本兼容 | 低 | delta-spark 与 PySpark 4.x 兼容 |
| 磁盘不足 (56GB) | 低 | Parquet 压缩率高，2000 万行约 1.2GB，完全可控 |
| 生成数据耗时过长 | 低 | 6核并行生成，3-5 分钟可完成 |
