import polars as pl
import time
import glob
import os

# ====================== 配置项 ======================
PARQUET_DIR = r"D:\VScode python\bigdata\week_2\clean_data_partitioned"
TIME_WINDOW = 60    # 60秒 = 1分钟
CLICK_LIMIT = 30    # 1分钟内≥30次 → 爬虫嫌疑

start = time.time()

# ====================== 1. 轻量读取 ======================
lf_list = []
parquet_files = glob.glob(os.path.join(PARQUET_DIR, "behavior_type=*", "*.parquet"))

for fp in parquet_files:
    lf = pl.scan_parquet(fp).select("user_id", "timestamp")
    lf_list.append(lf)

# 合并 + 轻量去重
lf = pl.concat(lf_list).unique(subset=["user_id", "timestamp"])

# ====================== 2. 异常流量检测核心 ======================
print("🔍 正在检测高频点击爬虫账号...")

# 按用户+分钟窗口统计点击次数
lf_click_stats = (
    lf
    .with_columns((pl.col("timestamp") // TIME_WINDOW).alias("time_window"))
    .group_by("user_id", "time_window")
    .agg(pl.len().alias("click_count"))
    .filter(pl.col("click_count") >= CLICK_LIMIT)
)

# 提取异常账号
suspicious_users = lf_click_stats.select("user_id").unique()

# ====================== 3. 统计（修复版写法，无报错） ======================
total_users = lf.select(pl.col("user_id").n_unique()).collect().item()
total_actions = lf.select(pl.len()).collect().item()

suspicious_users_count = suspicious_users.select(pl.len()).collect().item()
suspicious_actions = (
    lf.join(suspicious_users, on="user_id", how="inner")
    .select(pl.len())
    .collect()
    .item()
)

# 占比
suspicious_action_rate = suspicious_actions / total_actions * 100

# ====================== 4. 输出报告 ======================
print("=" * 80)
print("🤖 AI 驱动·异常流量（爬虫/机器人）诊断报告")
print("=" * 80)
print(f"⏱️ 检测耗时：{time.time() - start:.2f} 秒")
print(f"📌 判定规则：用户1分钟内点击 ≥ {CLICK_LIMIT} 次 → 爬虫嫌疑")
print("-" * 80)
print(f"👥 总独立用户数：{total_users:,} 人")
print(f"⚠️  嫌疑异常账号数：{suspicious_users_count:,} 人")
print(f"🧮 总行为日志数：{total_actions:,} 条")
print(f"🚨 异常账号贡献流量：{suspicious_actions:,} 条")
print(f"🔥 异常流量占比：{suspicious_action_rate:.2f}%")
print("=" * 80)

# TOP10 嫌疑账号
top_suspicious = (
    lf_click_stats.group_by("user_id")
    .agg(pl.col("click_count").sum().alias("total_abnormal_clicks"))
    .sort("total_abnormal_clicks", descending=True)
    .limit(10)
    .collect()
)

print("\n🔴 TOP10 高频嫌疑账号：")
print(top_suspicious)
print("=" * 80)