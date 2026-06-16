import polars as pl
import time
import glob
import os

PARQUET_DIR = r"D:\VScode python\bigdata\week_2\clean_data_partitioned"
SESSION_TIMEOUT = 1800  # 30分钟
USE_COLS = ["user_id", "timestamp"]

start = time.time()

# 读取分区数据
lf_list = []
parquet_files = glob.glob(os.path.join(PARQUET_DIR, "behavior_type=*", "*.parquet"))

for fp in parquet_files:
    lf_single = pl.scan_parquet(fp)
    lf_list.append(lf_single)

# 合并 → 只保留 user_id + timestamp
lf = pl.concat(lf_list).select(USE_COLS)

# 去重
lf = lf.unique(subset=USE_COLS, keep="first")

# 超轻量会话识别
lf_session = (
    lf
    .sort("user_id", "timestamp")
    .with_columns(
        pl.col("timestamp").shift(1).over("user_id").alias("prev_ts"),
    )
    .with_columns(
        (pl.col("timestamp") - pl.col("prev_ts")).alias("timediff")
    )
    .with_columns(
        pl.when(
            (pl.col("timediff") > SESSION_TIMEOUT) | (pl.col("prev_ts").is_null())
        ).then(1).otherwise(0).alias("new_session")
    )
    .with_columns(
        pl.col("new_session").cum_sum().alias("session_id")
    )
    .drop("prev_ts")
)

# ====================== ✅ 修复点：直接 collect()，不加任何参数！======================
total_rows = lf_session.select(pl.len()).collect().item()
total_sessions = lf_session.select(pl.col("session_id").max()).collect().item()
preview = lf_session.limit(10).collect()


print("=" * 70)
print(f"✅ 识别总会话数：{total_sessions:,}")
print(f"⏱️ 总耗时：time.time() - start:.2f 秒")

print("\n🔍 前10行预览：")
print(preview)