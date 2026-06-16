import polars as pl
import time
import glob
import os

# ====================== 配置项 ======================
PARQUET_DIR = r"D:\VScode python\bigdata\week_2\clean_data_partitioned"
PV = "pv"
INTERACT = ["fav", "cart"]
BUY = "buy"

start = time.time()

# ====================== 1. 轻量读取分区数据 ======================
lf_list = []
parquet_files = glob.glob(os.path.join(PARQUET_DIR, "behavior_type=*", "*.parquet"))

for fp in parquet_files:
    bt = fp.split("behavior_type=")[1].split(os.sep)[0]
    lf = pl.scan_parquet(fp).select("user_id")
    lf = lf.with_columns(pl.lit(bt).alias("behavior_type"))
    lf_list.append(lf)

lf = pl.concat(lf_list)

# ====================== 2. 去重：用户+行为唯一 ======================
lf_user_behavior = lf.unique(subset=["user_id", "behavior_type"])

# ====================== 3. 漏斗统计 ======================
user_pv = lf_user_behavior.filter(pl.col("behavior_type") == PV).select("user_id")
user_interact = lf_user_behavior.filter(pl.col("behavior_type").is_in(INTERACT)).select("user_id")
user_buy = lf_user_behavior.filter(pl.col("behavior_type") == BUY).select("user_id")

# 第一层：浏览用户数
step1_cnt = user_pv.select(pl.col("user_id").n_unique()).collect().item()

# 第二层：有浏览 & 有互动
step2_cnt = (
    user_pv.join(user_interact, on="user_id")
    .select(pl.col("user_id").n_unique())
    .collect().item()
)

# 第三层：有浏览 & 有互动 & 有购买
step3_cnt = (
    user_pv.join(user_interact, on="user_id").join(user_buy, on="user_id")
    .select(pl.col("user_id").n_unique())
    .collect().item()
)

# ====================== 转化率 ======================
rate1 = (step2_cnt / step1_cnt * 100) if step1_cnt > 0 else 0
rate2 = (step3_cnt / step2_cnt * 100) if step2_cnt > 0 else 0
total_rate = (step3_cnt / step1_cnt * 100) if step1_cnt > 0 else 0

# ====================== 输出 ======================

print(f"⏱️ 总耗时：{time.time() - start:.2f} 秒")
print("-" * 70)
print(f"【第一层｜浏览用户】：{step1_cnt:,} 人")
print(f"【第二层｜互动用户】：{step2_cnt:,} 人   ｜ 转化率：{rate1:.2f}%")
print(f"【第三层｜购买用户】：{step3_cnt:,} 人   ｜ 转化率：{rate2:.2f}%")
print("-" * 70)
print(f"✅ 整体购买转化率：{total_rate:.2f}%")
print("=" * 70)