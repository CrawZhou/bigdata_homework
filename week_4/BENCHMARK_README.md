# Polars 性能优化对比测试

## 📊 项目概述

本项目对比了原始 Polars 实现与优化版本在处理亿级数据时的性能差异。

## 🔍 发现的问题

### 原始代码的性能瓶颈

1. **冗余的 Collect 操作**
   ```python
   # ❌ 原始代码 - 频繁 collect
   cleaned_count = self.cleaned_data.select(pl.len()).collect().item()
   original_count = self.raw_data.select(pl.len()).collect().item()
   
   before_count = self.cleaned_data.select(pl.len()).collect().item()
   after_count = self.cleaned_data.select(pl.len()).collect().item()
   ```

2. **过早转换为 Pandas**
   ```python
   # ❌ 原始代码 - 转 Pandas 处理会话识别
   session_df = self.cleaned_data.select(...).collect()
   session_pd = session_df.to_pandas()
   # 使用 Python 循环处理
   ```

3. **未利用 Predicate Pushdown**
   - 过滤操作分散在多处
   - 没有在数据读取后立即应用过滤条件

4. **重复扫描数据**
   ```python
   # ❌ 原始代码 - 多次扫描同一数据集
   pv_users = user_behavior.filter(...).select("user_id")
   interact_users = user_behavior.filter(...).select("user_id")
   buy_users = user_behavior.filter(...).select("user_id")
   ```

## ✨ 优化方案

### 1. 减少 Collect 调用

```python
# ✅ 优化版本 - 链式调用，延迟 collect
self.cleaned_data = (
    self.raw_data
    .filter(pl.col("timestamp").is_not_null() & (pl.col("timestamp") != 0))
    .filter(pl.col("behavior_type").is_in(valid_behaviors))
    .drop_nulls()
)

# 只 collect 一次获取统计信息
stats = self.raw_data.select(
    pl.len().alias("original"),
    self.cleaned_data.select(pl.len()).alias("cleaned")
).collect()
```

### 2. 使用窗口函数替代 Pandas

```python
# ✅ 优化版本 - Polars 原生窗口函数
session_lf = (
    self.cleaned_data
    .select(["user_id", "timestamp"])
    .unique()
    .sort(["user_id", "timestamp"])
    .with_columns([
        pl.col("timestamp").shift(1).over("user_id").alias("prev_ts"),
    ])
    .with_columns([
        (pl.col("timestamp") - pl.col("prev_ts")).alias("timediff"),
    ])
    .with_columns([
        (
            (pl.col("timediff") > session_timeout) | 
            pl.col("prev_ts").is_null()
        ).alias("new_session")
    ])
    .with_columns([
        pl.col("new_session").cast(pl.Int32).cum_sum().over("user_id").alias("session_id")
    ])
)
```

### 3. 条件聚合减少扫描

```python
# ✅ 优化版本 - 一次扫描完成所有统计
funnel_stats = (
    self.cleaned_data
    .unique(["user_id", "behavior_type"])
    .select([
        pl.col("user_id").filter(pl.col("behavior_type") == "pv").n_unique().alias("pv_users"),
        pl.col("user_id").filter(pl.col("behavior_type").is_in(["cart", "fav"])).n_unique().alias("interact_users"),
        pl.col("user_id").filter(pl.col("behavior_type") == "buy").n_unique().alias("buy_users"),
    ])
)
```

### 4. 批量 Collect

```python
# ✅ 优化版本 - 使用 pl.collect_all()
stats = pl.collect_all([
    suspicious_users.select(pl.len()).alias("suspicious_count"),
    self.cleaned_data.select(pl.col("user_id").n_unique()).alias("total_users"),
    self.cleaned_data.select(pl.len()).alias("total_actions")
])
```

## 🚀 运行测试

### 前置条件

确保已安装依赖：
```bash
pip install polars pandas duckdb
```

### 执行基准测试

```bash
python benchmark.py
```

### 输出文件

- `benchmark_report.json` - 详细性能对比报告
- `benchmark.log` - 处理日志

## 📈 预期性能提升

根据优化技术，预期可以获得：

1. **内存占用降低**: 30-50%
   - 减少中间结果的物化
   - LazyFrame 流式处理

2. **运行时间缩短**: 20-40%
   - 减少 collect 次数
   - 利用 Predicate Pushdown
   - 避免 Pandas 转换开销

3. **代码可读性提升**: 
   - 更简洁的链式调用
   - 更符合 Polars 最佳实践

## 💡 关键优化技术总结

| 技术 | 说明 | 预期收益 |
|------|------|----------|
| 减少 Collect | 避免中断 Lazy 执行计划 | ⭐⭐⭐ |
| Predicate Pushdown | 过滤条件下推到数据源 | ⭐⭐⭐ |
| 窗口函数 | 使用 `.over()` 进行分组计算 | ⭐⭐ |
| 条件聚合 | 一次扫描完成多个统计 | ⭐⭐⭐ |
| 批量 Collect | `pl.collect_all()` 并行收集 | ⭐⭐ |

## 🔬 测试配置

默认配置参数：
- 数据源：`D:\VScode python\bigdata\week_3\m1_final_clean.parquet`
- 行为类型：`['pv', 'cart', 'fav', 'buy']`
- 会话超时：1800 秒（30 分钟）
- 异常检测：60 秒内 ≥30 次点击
- 迭代次数：3 次

## 📝 注意事项

1. **内存管理**: 确保有足够内存处理峰值数据
2. **Parquet 压缩**: 使用 snappy 压缩平衡 IO 和 CPU
3. **日志记录**: 详细日志可能影响性能，生产环境可关闭

## 🎯 后续优化方向

1. 使用 Streaming Mode 处理超大数据集
2. 分区并行处理
3. 使用 `polars.testing` 验证结果一致性
4. 添加更多性能指标（内存、CPU 等）
