# 技术实现文档

## 模块 0：基础设施（前置 Task）

### 0.1 Spark 配置模块 (`config/spark_config.py`)
- 定义 `get_spark_session(app_name)` 工厂函数
- 默认配置：local[*], driver 3g, executor 4g, shuffle.partitions=200
- 启用 AQE 全套：adaptive.enabled, coalescePartitions, skewJoin, localShuffleReader
- 挂载 Delta Lake extension 和 DeltaCatalog

### 0.2 性能基准工具 (`utils/benchmark.py`)
- `Benchmark` 类，接收操作名称
- `start()` / `stop()` 方法记录时间
- `report()` 输出：耗时(秒)、Spark UI 关键指标（可选）
- 支持 `format_report(optimized: dict, before: dict)` 生成对比表

### 0.3 通用工具 (`utils/helpers.py`)
- `print_section(title)` 格式化输出
- `get_table_size(spark, table_path)` 返回行数和物理大小
- `compare_execution_plans(spark, df1, df2)` 

---

## 模块 1：数据生成 (`scripts/01_generate_data.py`)

### 目标
生成 2000 万行 orders + 5 张维度表，内建设计好的倾斜和脏数据。

### 技术方案

**orders 表生成策略**：
- 使用 Python `random` + `numpy` 按行流式生成（避免内存爆炸）
- `customer_id`: numpy.random.zipf(2.5) → 模运算映射到 0~500000，Top 5 占 40%
- `category_id`: random.choices() 按概率分布 [0.50, 0.20, 0.15, 0.08, 0.05, 0.02]
- `order_amount`: numpy.random.lognormal(mean=4.5, sigma=1.2)，5% 设为 None
- `shipping_city`: 15% None，其余按权重分配到城市列表
- `order_date`: 从 2023-01-01 到 2025-12-31 均匀随机
- `order_id`: UUID 风格（时间戳前缀 + 随机后缀）
- `payment_method`: 含空字符串和 None 混合（5% 脏数据）
- `created_at`: order_date + 随机时间偏移，1% 设为未来时间（2027年）

**维度表生成策略**：
- `dim_customer` (50万): 包含 vip_level 倾斜分布（普通 70%，银卡 20%，金卡 8%，钻卡 2%）
- `dim_product` (10万): 品牌分布中等倾斜，含 unit_price 长尾分布
- `dim_seller` (2000): 均匀分布，含地区字段
- `dim_category` (6): 手工硬编码
- `dim_date` (1096): 程序生成日历表

**输出格式**：Delta Lake 表，写入 `data/warehouse/stg_orders` 等

### 验收
- 所有 6 张表生成成功
- `stg_orders.count()` == 2000 万
- customer_id Top 5 占比验证：>35%

---

## 模块 2：数仓构建 (`scripts/02_build_warehouse.py`)

### 目标
数据清洗 + 维度建模，将原始数据转为 ODS 层 Delta 表。

### ETL 规则
1. `order_amount` NULL → 填充为 0（标记为异常订单）
2. `shipping_city` NULL → 填充为 "未知"
3. `payment_method` 空字符串 → 填充为 "未知"
4. `created_at` 未来时间 → 替换为 `order_date` 当天 23:59:59
5. 去重：按 order_id 去重，保留最新记录
6. `order_status` → 标准化为 ["已完成", "待支付", "已取消", "配送中", "退款中"]

### Delta Lake 表结构
- `data/warehouse/ods_orders`（清洗后事实表）
- `data/warehouse/dim_customer`
- `data/warehouse/dim_product`
- `data/warehouse/dim_seller`
- `data/warehouse/dim_category`
- `data/warehouse/dim_date`

### 验收
- ods_orders NULL 率为 0（关键字段）
- shipping_city 无 NULL（已填充为"未知"）
- order_amount >= 0
- 所有维度表主键唯一

---

## 模块 3：数据倾斜处理 (`scripts/03_module_skew.py`)

### Skill 对接
**触发**: `Spark 作业性能诊断` → **路由到**: `数据倾斜处理`

### 场景 1：GroupBy 倾斜
```
优化前：ods_orders.groupBy("customer_id").agg(sum("order_amount"))
         → 单 Task 处理 Top customer，耗时为中位数 10x+
诊断： 采样统计 Top 5 customer 占比 → 确认重度倾斜
优化：  加盐打散两阶段聚合
  Phase 1: concat(customer_id, "_", rand() % N) → partial sum
  Phase 2: groupBy(customer_id) → final sum
对比：  Shuffle Read/Write 分布 → max/median ratio
```

### 场景 2：Join 倾斜
```
优化前：ods_orders.join(dim_customer, "customer_id")
         → SortMergeJoin，倾斜 key 所在的 partition Shuffle 量大
优化：  spark.sql.adaptive.skewJoin.enabled=true（AQE 自动拆分）
        若 AQE 无效 → 手动拆分倾斜 key + Union
对比：  Stage duration max vs median
```

### 验证指标
- [ ] GroupBy Task 耗时 max/median 从 >5x 降至 <2x
- [ ] Join Stage 各 Task Shuffle Read Size 方差显著降低
- [ ] 优化前后输出结果一致

---

## 模块 4：Join 策略调优 (`scripts/04_module_join.py`)

### Skill 对接
**触发**: `Spark 作业性能诊断` → **路由到**: `Join 策略调优`

### 场景：多表 Join 查询
```sql
SELECT o.*, c.customer_name, p.product_name, s.seller_name, cat.category_name
FROM ods_orders o
JOIN dim_customer c ON o.customer_id = c.customer_id
JOIN dim_product p ON o.product_id = p.product_id
JOIN dim_seller s ON o.seller_id = s.seller_id
JOIN dim_category cat ON o.category_id = cat.category_id
WHERE o.order_date >= '2025-01-01'
```

### 优化步骤
1. **基线测试**：不加任何 hint，记录执行计划和耗时
2. **统计信息收集**：`ANALYZE TABLE ... COMPUTE STATISTICS`
3. **Broadcast 阈值调优**：
   - `spark.sql.autoBroadcastJoinThreshold` 从默认 10MB → 调整为合理值
   - 维度表大小估算：dim_customer ~15MB, dim_product ~5MB, dim_seller <1MB, dim_category <1KB
4. **策略对比**：
   - 全部 Broadcast: `/*+ BROADCAST(c, p, s, cat) */`
   - AQE 自动选择
   - 仅小表 Broadcast

### 验证指标
- [ ] SortMergeJoin 数量从 4 个减少至 0-1 个
- [ ] Shuffle 数据量降低 >90%
- [ ] 查询总耗时降低 >50%

---

## 模块 5：执行计划优化 (`scripts/05_module_plan.py`)

### Skill 对接
**触发**: `Spark 作业性能诊断` → **路由到**: `执行计划优化`

### 场景 1：谓词下推失效
```
优化前：SELECT * FROM ods_orders WHERE YEAR(order_date) = 2025
         → YEAR() 函数包裹导致无法下推，全表扫描
优化：  SELECT * FROM ods_orders WHERE order_date >= '2025-01-01' AND order_date < '2026-01-01'
验证：  explain() 中 PushedFilters 包含 IsNotNull 和时间范围
```

### 场景 2：分区裁剪失效
```
优化前：SELECT * FROM ods_orders WHERE order_date + INTERVAL 1 DAY > '2025-06-01'
优化：  重写为 order_date > '2025-05-31'
```

### 场景 3：连续 Shuffle 合并
```
优化前：GROUP BY customer_id, category_id → Shuffle
        → 再 GROUP BY customer_id → 又一次 Shuffle
优化：  合并为一个 GROUP BY 或使用窗口函数窗口聚合
```

### 验证指标
- [ ] PushedFilters 从空 → 包含有效过滤条件
- [ ] 扫描数据量降低 >50%
- [ ] Exchange 节点数量减少

---

## 模块 6：小文件治理 (`scripts/06_module_smallfiles.py`)

### Skill 对接
**触发**: `Spark 作业性能诊断` → **路由到**: `小文件治理`

### 问题制造
在数据生成阶段，orders 表使用多个 partition 写入（`repartition(200)`），每个 partition 产生多个 Delta 文件。

### 检测
```python
# 检测小文件
files = spark.sql("DESCRIBE DETAIL ods_orders").select("numFiles", "sizeInBytes")
avg_file_size = sizeInBytes / numFiles
# 若 avg_file_size < 1MB 或 numFiles > 500 → 触发优化
```

### 优化方案
1. **Delta Compaction**：`OPTIMIZE ods_orders`（自动合并小文件为 1GB 大文件）
2. **读端合并**：调整 `spark.sql.files.maxPartitionBytes` 和 `openCostInBytes`
3. **写端控制**：使用 `coalesce(N)` 控制输出文件数

### 验证指标
- [ ] 文件数减少 >80%
- [ ] 查询 Task 数从 >5000 降至 <200
- [ ] 全表扫描耗时降低 >50%
