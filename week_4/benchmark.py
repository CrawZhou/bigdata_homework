import time
import polars as pl
import logging
from pathlib import Path

# 配置日志
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def benchmark_transform_performance():
    """对transform方法进行性能基准测试，对比优化前后"""
    print("🚀 开始 Transform 阶段性能基准测试...")
    
    # 设置输入文件路径
    input_file = r'D:\VScode python\bigdata\week_3\m1_final_clean.parquet'
    
    if not Path(input_file).exists():
        print(f"❌ 输入文件不存在: {input_file}")
        return
        
    # 读取数据
    print("📥 加载测试数据...")
    raw_data = pl.scan_parquet(input_file)
    
    print(f"📊 加载的数据行数: {raw_data.select(pl.len()).collect().item():,}")
    
    # 执行transform阶段（数据清洗 -> 去重 -> 会话识别 -> 异常检测 -> 漏斗分析）
    print("🔄 开始 Transform 阶段性能测试...")
    
    start_time = time.time()
    
    # 1. 数据清洗
    logger.info("🧹 执行数据清洗...")
    cleaned_data = raw_data.filter(
        (pl.col("timestamp").is_not_null()) &
        (pl.col("timestamp") != 0) &
        (pl.col("behavior_type").is_in(['pv', 'cart', 'fav', 'buy']))
    ).drop_nulls()
    
    # 2. 精密去重
    logger.info("🎯 执行精密去重...")
    cleaned_data = cleaned_data.unique(
        subset=['user_id', 'item_id', 'behavior_type', 'timestamp'],
        keep='first'
    )
    
    # 3. 会话识别
    logger.info("👥 执行会话识别...")
    df_sorted = cleaned_data.sort(["user_id", "timestamp"])
    df_with_features = df_sorted.with_columns([
        # 计算与前一行的时间差
        (pl.col("timestamp") - pl.col("timestamp").shift(1).over("user_id")).alias("time_diff"),
        # 当用户改变或时间差超过阈值时，标记为新会话
        pl.when(
            (pl.col("user_id") != pl.col("user_id").shift(1)) |
            (pl.col("timestamp") - pl.col("timestamp").shift(1).over("user_id") > 1800)  # 30分钟
        ).then(1).otherwise(0).alias("new_session_flag")
    ])
    session_data = df_with_features.with_columns([
        pl.col("new_session_flag").cum_sum().over("user_id").alias("session_id")
    ]).select(["user_id", "timestamp", "session_id"])
    
    # 4. 异常检测
    logger.info("🚨 执行异常检测...")
    click_stats = (
        cleaned_data
        .with_columns((pl.col("timestamp") // 60).alias("time_window"))  # 1分钟窗口
        .group_by("user_id", "time_window")
        .agg(pl.len().alias("click_count"))
        .filter(pl.col("click_count") >= 30)  # 1分钟内≥30次点击
    )
    suspicious_users = click_stats.select("user_id").unique()
    
    # 5. 漏斗分析
    logger.info("📊 执行漏斗分析...")
    user_behavior = cleaned_data.unique(["user_id", "behavior_type"])
    
    # 定义漏斗步骤
    pv_users = user_behavior.filter(pl.col("behavior_type") == "pv").select("user_id")
    interact_users = user_behavior.filter(pl.col("behavior_type").is_in(["cart", "fav"])).select("user_id")
    buy_users = user_behavior.filter(pl.col("behavior_type") == "buy").select("user_id")

    # 计算各步骤用户数
    step1 = pv_users.select(pl.col("user_id").n_unique()).collect().item()
    step2 = (
        pv_users.join(interact_users, on="user_id")
        .select(pl.col("user_id").n_unique())
        .collect().item()
    )
    step3 = (
        pv_users.join(interact_users, on="user_id")
        .join(buy_users, on="user_id")
        .select(pl.col("user_id").n_unique())
        .collect().item()
    )
    
    # 计算转化率
    rate1 = step2 / step1 * 100 if step1 > 0 else 0
    rate2 = step3 / step2 * 100 if step2 > 0 else 0
    total_rate = step3 / step1 * 100 if step1 > 0 else 0

    # 结束计时
    end_time = time.time()
    elapsed_time = end_time - start_time
    
    print(f"✅ Transform 阶段完成!")
    print(f"⏱️ 总耗时: {elapsed_time:.2f} 秒")
    print(f"📈 处理速度: {raw_data.select(pl.len()).collect().item() / elapsed_time:,.0f} 行/秒")
    
    print(f"\n📊 漏斗分析结果:")
    print(f"  浏览用户: {step1:,} 人")
    print(f"  互动用户: {step2:,} 人 (转化率: {rate1:.2f}%)")
    print(f"  购买用户: {step3:,} 人 (转化率: {rate2:.2f}%)")
    print(f"  整体转化率: {total_rate:.2f}%")
    
    return elapsed_time


if __name__ == "__main__":
    benchmark_transform_performance()