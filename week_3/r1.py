import polars as pl
import time
import glob
import os

PARQUET_DIR = r"D:\VScode python\bigdata\week_2\clean_data_partitioned"
USE_COLS = ["user_id", "item_id", "behavior_type", "timestamp"]

start = time.time()

# 自动扫描所有 parquet 文件
lf_list = []
parquet_files = glob.glob(os.path.join(PARQUET_DIR, "behavior_type=*", "*.parquet"))

for fp in parquet_files:

    bt = fp.split("behavior_type=")[1].split(os.sep)[0]
    
    # 惰性读取单个文件
    lf_single = pl.scan_parquet(fp)
    
    # 手动添加分区字段（关键！）
    lf_single = lf_single.with_columns(
        pl.lit(bt).alias("behavior_type")
    )
    
    lf_list.append(lf_single)

# 合并所有 LazyFrame
lf = pl.concat(lf_list)

# 只保留需要的4列
lf = lf.select(USE_COLS)

# 统计行数 
before_count = lf.select(pl.len()).collect().item()

# 精密去重 
lf_deduped = lf.unique(subset=USE_COLS, keep="first")
after_count = lf_deduped.select(pl.len()).collect().item()

# 输出 
print("=" * 60)
print(f"去重前行数：{before_count:,}")
print(f"去重后行数：{after_count:,}")
print(f"删除重复行数：{before_count - after_count:,}")
print(f"重复率：{(before_count - after_count) / before_count * 100:.10f}%")
print(f"总耗时：{time.time() - start:.2f} 秒")
print("=" * 60)