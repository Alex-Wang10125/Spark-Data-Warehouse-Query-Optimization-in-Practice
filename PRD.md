# Spark 数仓查询优化实战 — 完整 PRD

## 1. 项目目标

构建一个模拟真实电商数仓场景的 PySpark 项目，通过内建数据问题 + 针对性优化，产出 **可量化、可复现、经得起深挖** 的性能对比成果。

## 2. 环境约束

| 项目 | 值 |
|---|---|
| OS | Ubuntu Linux (虚拟机) |
| CPU | 6 核 |
| RAM | 7.2 GB (可用 5.2 GB) |
| 磁盘 | 56 GB 可用 |
| Python | 3.14.4（使用 `/home/alex/agent_env/bin/python`） |
| PySpark | 4.1.2 |
| Java | OpenJDK 17.0.18 |
| 存储格式 | **Delta Lake** |
| 仓库路径 | `/home/alex/Projects_A/Spark` |

## 3. 数据模型

### 3.1 事实表：`orders`（订单表）

目标行数：**2000 万行**（可基于压力测试动态调整，不设硬上限）

| 列名 | 类型 | 说明 | 问题设计 |
|---|---|---|---|
| order_id | Long | 订单 ID | UUID 风格主键，非单调递增 |
| customer_id | Long | 客户 ID | **重度倾斜** — Top 5 用户占 40% 订单 |
| product_id | Long | 商品 ID | 均匀分布 |
| seller_id | Long | 卖家 ID | 均匀分布 |
| category_id | Integer | 品类 ID | **低基数** — 仅 6 个品类，但其中「电子产品」占 50% |
| order_amount | Decimal(15,2) | 订单金额 | 含 5% NULL（脏数据） |
| order_status | String | 订单状态 | 「已完成」占 70%，其余状态稀疏 |
| order_date | Date | 订单日期 | 跨 3 年 (2023-01-01 ~ 2025-12-31) |
| shipping_city | String | 收货城市 | **含 15% NULL**，Top 3 城市占 60% |
| payment_method | String | 支付方式 | 含空字符串和 NULL（混合脏数据） |
| created_at | Timestamp | 创建时间 | 存在少量未来时间（脏数据） |

### 3.2 维度表

| 表名 | 行数 | 关键列 | 说明 |
|---|---|---|---|
| `dim_customer` | 50 万 | customer_id, customer_name, vip_level, register_date, city | 客户维表 |
| `dim_product` | 10 万 | product_id, product_name, category_id, brand, unit_price | 商品维表 |
| `dim_seller` | 2000 | seller_id, seller_name, region, rating | 卖家维表 |
| `dim_category` | 6 | category_id, category_name, parent_category | 品类维表（低基数） |
| `dim_date` | 1096 | date_id, year, month, day, week_of_year | 日期维表 |

### 3.3 星型模型关系

```
orders (事实表)
  ├── FK customer_id → dim_customer.customer_id
  ├── FK product_id  → dim_product.product_id
  ├── FK seller_id   → dim_seller.seller_id
  ├── FK category_id → dim_category.category_id
  └── FK order_date  → dim_date.date_id
```

## 4. 内建数据问题清单

以下问题在数据生成阶段即注入，用于后续优化模块验证：

| # | 问题类型 | 具体表现 | 计划应对模块 |
|---|---|---|---|
| P1 | 数据倾斜 | customer_id 的 Top 5 占 40%，category_id 分布严重不均 | 数据倾斜处理 |
| P2 | Join 策略不当 | 默认 SortMergeJoin 对维度表未启用 Broadcast；大字段膨胀 | Join 策略调优 |
| P3 | 谓词下推失效 | 对分区/日期字段使用函数包裹导致全表扫描 | 执行计划优化 |
| P4 | 小文件 | orders 表以多分区写入产生大量小文件 | 小文件治理 |
| P5 | NULL 倾斜 | shipping_city 15% NULL + order_amount 5% NULL | 数据倾斜处理 |
| P6 | 低基数 GroupBy | category_id 仅 6 个值但 2000 万行需要聚合 | 执行计划优化 |

## 5. 优化模块（4 个核心场景）

### 模块 1：数据倾斜处理
- **触发场景**：按 customer_id 做 GroupBy 聚合 + 大表 Join
- **优化手段**：倾斜 key 检测 → 加盐打散两阶段聚合 → AQE 倾斜 Join
- **验证指标**：Task 耗时 max/median 比从 >5x 降至 <2x

### 模块 2：Join 策略调优
- **触发场景**：orders JOIN dim_customer / dim_product 等多表关联
- **优化手段**：统计信息收集 → Broadcast 阈值调整 → Join Hint 验证
- **验证指标**：SortMergeJoin → BroadcastJoin，Shuffle 数据量降低 >90%

### 模块 3：执行计划优化
- **触发场景**：分区裁剪失效、谓词下推失效、连续 Shuffle
- **优化手段**：消除函数包裹分区字段 → 启用统计信息 → 合并 Shuffle
- **验证指标**：PushedFilters 从空变为有效，扫描数据量降低 >50%

### 模块 4：小文件治理
- **触发场景**：orders 表查询 Task 数异常多（>5000），单 Task 处理 <1MB
- **优化手段**：Delta Lake Compaction → coalesce/repartition → 调整 maxPartitionBytes
- **验证指标**：Task 数量降低 >80%，查询耗时降低 >50%

## 6. 验收标准

- [ ] 所有 4 个模块通过测试，均输出「优化前 vs 优化后」对比数据
- [ ] 至少 3 个模块的性能提升 >2x
- [ ] 每个模块有可复现脚本和独立文档说明
- [ ] Delta Lake 表的 time-travel 可用于回滚验证
- [ ] Git 仓库含中文 README + 英文 README
