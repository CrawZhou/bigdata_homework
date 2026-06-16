
import polars as pl
import time
import glob
import os
import shutil

# ====================== 配置项 ======================
PARQUET_DIR = r"D:\VScode python\bigdata\week_2\clean_data_partitioned"
OUTPUT_PATH = "m1_final_clean.parquet"  # 最终输出文件
# 添加 session_id 到核心字段列表
USE_COLS = ["user_id", "item_id", "behavior_type", "timestamp", "session_id"]  # 核心字段

start = time.time()

# ====================== 1. 读取分区Parquet（旧版Polars兼容） ======================
print("🔍 正在读取原始分区数据...")
lf_list = []
parquet_files = glob.glob(os.path.join(PARQUET_DIR, "behavior_type=*", "*.parquet"))

for fp in parquet_files:
    # 从路径提取 behavior_type 分区字段
    bt = fp.split("behavior_type=")[1].split(os.sep)[0]
    
    # 只读需要的列，减少内存
    lf_single = pl.scan_parquet(fp).select(
        "user_id", "item_id", "timestamp"
    )
    
    # 手动添加分区列 behavior_type
    lf_single = lf_single.with_columns(
        pl.lit(bt).alias("behavior_type"),
        # 生成 session_id：使用 user_id 和 timestamp 组合生成唯一 session_id
        pl.concat_str([
            pl.col("user_id"), 
            (pl.col("timestamp").cast(pl.Utf8).str.slice(0, 8))  # 取时间戳前8位作为日期部分
        ]).alias("session_id")
    )
    
    lf_list.append(lf_single)

# 合并所有数据
lf = pl.concat(lf_list).select(USE_COLS)

# ====================== 2. M1核心清洗：去重（任务1标准） ======================
print("🔄 正在执行精密去重（4字段唯一）...")
lf_clean = lf.unique(
    subset=["user_id", "item_id", "behavior_type", "timestamp"],
    keep="first"
)

# ====================== 3. 导出最终干净数据 ======================
print(f"💾 正在导出干净数据 → {OUTPUT_PATH} ...")
# 流式导出，绝不爆内存
lf_clean.sink_parquet(
    OUTPUT_PATH,
    compression="snappy"  # 高压索、快读取
)

# ====================== 4. 统计最终指标 ======================
# 总行数
final_row_count = lf_clean.select(pl.len()).collect().item()

# 文件大小（MB）
final_file_size = round(
    os.path.getsize(OUTPUT_PATH) / 1024 / 1024, 2
) if os.path.exists(OUTPUT_PATH) else 0

# ====================== 5. 输出 M1 固化报告 ======================
print("\n" + "=" * 80)
print("🏆 M1 最终数据固化完成（流批一体基座就绪）")
print("=" * 80)
print(f"✅ 最终干净数据文件：{OUTPUT_PATH}")
print(f"📊 最终数据总行数：{final_row_count:,} 行")
print(f"📦 最终文件大小：{final_file_size} MB")
print(f"⏱️  总耗时：{time.time() - start:.2f} 秒")
print("=" * 80)
print("\n🎯 数据已完全就绪，可直接用于 M2 流批一体管道！")