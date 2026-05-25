# Spark Data Warehouse Query Optimization in Practice

A local PySpark + Delta Lake performance optimization project simulating four core performance bottlenecks in real-world e-commerce data warehouses, producing quantifiable optimization results.

## Environment

| Item | Config |
|---|---|
| OS | Ubuntu Linux (VM) |
| CPU | 6 cores |
| RAM | 7.2 GB |
| Disk | 56 GB |
| Python | 3.14.4 |
| PySpark | 4.1.1 |
| Delta Lake | 4.2.0 (delta-spark_2.13) |
| Java | OpenJDK 17 |

## Project Structure

```
Spark/
├── config/
│   └── spark_config.py          # SparkSession factory + Delta Lake config
├── scripts/
│   ├── 01_generate_data.py      # Generate 5 dimension tables
│   ├── 02_generate_orders.py    # Generate 10M-row orders fact table (with skew & dirty data)
│   ├── 02_build_warehouse.py    # ETL cleaning + build ODS layer
│   ├── 03_module_skew.py        # Module 1: Data Skew Handling
│   ├── 04_module_join.py        # Module 2: Join Strategy Tuning
│   ├── 05_module_plan.py        # Module 3: Execution Plan Optimization
│   └── 06_module_smallfiles.py  # Module 4: Small File Governance
├── utils/
│   ├── benchmark.py             # Performance benchmark timer
│   └── helpers.py               # Utility functions
├── output/
│   └── optimization_report.md   # Overall optimization report
├── PRD.md                       # Product Requirements Document
├── ARCHITECTURE.md              # Technical architecture
├── TECHNICAL_DESIGN.md          # Technical implementation
├── TASKS.md                     # Task breakdown
├── README.md                    # Chinese version
└── README_EN.md                 # This file
```

## Data Model

```
ods_orders (Fact, 10M rows)
  ├── FK customer_id → dim_customer (500K)
  ├── FK product_id  → dim_product  (100K)
  ├── FK seller_id   → dim_seller   (2K)
  ├── FK category_id → dim_category (6)
  └── FK order_date  → dim_date     (1,096)
```

## Four Optimization Modules

### Module 1: Data Skew Handling

**Problem**: customer_id is heavily skewed — Top 5 customers account for 38% of orders.

**Solution**: AQE skewJoin auto-splits skewed partitions + Broadcast Hash Join eliminates shuffle.

**Result**: Broadcast Join 1.29x speedup. AQE skewJoin benefits expected to be more pronounced on multi-node clusters.

```bash
python scripts/03_module_skew.py
```

### Module 2: Join Strategy Tuning

**Problem**: orders JOIN dim_customer defaults to SortMergeJoin with heavy shuffle.

**Solution**: Enable Broadcast Hash Join (dim_customer is only 35MB, well under threshold).

**Result**: 1.59x speedup, Exchange nodes halved (4→2), shuffle eliminated.

```bash
python scripts/04_module_join.py
```

### Module 3: Execution Plan Optimization

**Problem**: `WHERE YEAR(order_date) = 2025` wraps the partition column in a function, breaking predicate pushdown → full table scan.

**Solution**: Rewrite as `WHERE order_date >= '2025-01-01' AND order_date < '2026-01-01'`.

**Result**: 1.49x speedup, PushedFilters goes from empty to effective, ~67% less data scanned.

```bash
python scripts/05_module_plan.py
```

### Module 4: Small File Governance

**Problem**: Multi-partition writes produce many small files, causing excessive task scheduling overhead.

**Solution**: Delta Lake `OPTIMIZE` compaction + read-side `maxPartitionBytes` tuning.

**Result**: Compaction 1.65x + read tuning 1.95x combined, 99%+ file count reduction.

```bash
python scripts/06_module_smallfiles.py
```

## Quick Start

### 1. Setup Python Environment

```bash
python -m venv agent_env
source agent_env/bin/activate
pip install pyspark==4.1.1 delta-spark==4.2.0
```

### 2. Run Scripts in Order

```bash
# Phase 2: Data Generation
python scripts/01_generate_data.py    # Dimension tables
python scripts/02_generate_orders.py  # Fact table (10M rows)
python scripts/02_build_warehouse.py  # ETL cleaning

# Phase 4: Optimization Modules (can run independently)
python scripts/03_module_skew.py      # Data Skew
python scripts/04_module_join.py      # Join Strategy
python scripts/05_module_plan.py      # Execution Plan
python scripts/06_module_smallfiles.py # Small File Governance
```

### 3. View Optimization Report

The complete before/after comparison report is at `output/optimization_report.md`.

## Results Summary

| Module | Technique | Speedup |
|---|---|---|
| Data Skew | AQE skewJoin / Broadcast Join | 1.07x / 1.29x |
| Join Strategy | Broadcast Hash Join | 1.59x |
| Execution Plan | Predicate Pushdown Fix | 1.49x |
| Small Files | Delta OPTIMIZE + Read Tuning | 1.65x / 1.95x |

## Key Technical Insights

- **Spark Config**: `spark.local.dir` must point to real disk (not tmpfs) to avoid shuffle disk quota errors
- **Delta Lake**: `DESCRIBE DETAIL` for table metadata, `OPTIMIZE` for one-click compaction
- **Random Generation**: `_cumulative_when()` requires `.withColumn()` materialization of random columns to avoid Catalyst generating independent Rand nodes per branch
- **Single-node vs Cluster**: Broadcast Join, predicate pushdown, and compaction show clear wins on single-node; AQE skewJoin needs multi-node for full benefit

## License

MIT
