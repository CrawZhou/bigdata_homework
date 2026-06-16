#!/usr/bin/env python3
"""
使用 Polars Lazy API 进行大规模数据清洗与脱敏
处理流程：
1. 读取 large_data.csv
2. user_id 脱敏（SHA256）
3. 过滤 event_id 为空的行
4. 修复 event_type 拼写错误
5. 保存为 clean_data.parquet
6. 性能验证与文件体积对比
"""

import polars as pl
import hashlib
import time
import os

def hash_user_id(user_id: str) -> str:
    """使用 SHA256 对 user_id 进行哈希脱敏"""
    if user_id is None:
        return None
    # 将 user_id 转换为字符串后进行哈希
    user_str = str(user_id)
    # 使用 SHA256 哈希算法
    hash_object = hashlib.sha256(user_str.encode('utf-8'))
    # 返回十六进制哈希值
    return hash_object.hexdigest()

def clean_data_pipeline():
    """数据清洗主流水线"""
    print("开始数据清洗流水线...")

    # 记录开始时间
    start_time = time.time()

    # 输入输出文件路径
    input_file = "large_data.csv"
    output_file = "clean_data.parquet"

    # 检查输入文件是否存在
    if not os.path.exists(input_file):
        raise FileNotFoundError(f"输入文件 {input_file} 不存在")

    print(f"输入文件: {input_file}")
    print(f"输出文件: {output_file}")

    # 1. 使用 Polars Lazy API 读取数据
    print("\n步骤1: 读取数据...")
    lazy_df = pl.scan_csv(input_file)

    # 获取原始数据行数
    original_count = lazy_df.select(pl.len()).collect().item()
    print(f"原始数据总行数: {original_count:,}")

    # 2. 数据清洗转换
    print("\n步骤2: 数据清洗与转换...")
    cleaned_lazy_df = lazy_df.filter(
        # 过滤 event_id 为空的行
        pl.col("event_id").is_not_null() & (pl.col("event_id") != "")
    ).with_columns([
        # 3. user_id 脱敏 - 使用 SHA256
        pl.col("user_id").map_elements(hash_user_id).alias("masked_user_id"),
        # 4. 修复 event_type 拼写错误
        pl.when(pl.col("event_type") == "clik")
        .then(pl.lit("click"))
        .when(pl.col("event_type") == "logut")
        .then(pl.lit("logout"))
        .when(pl.col("event_type") == "regiser")
        .then(pl.lit("register"))
        .otherwise(pl.col("event_type")).alias("event_type")
    ]).drop("user_id")

    # 执行收集并获取清洗后的行数
    cleaned_count = cleaned_lazy_df.select(pl.len()).collect().item()
    filtered_count = original_count - cleaned_count

    print(f"过滤掉异常数据行数: {filtered_count:,}")
    print(f"清洗后数据行数: {cleaned_count:,}")
    print(f"数据保留率: {(cleaned_count / original_count * 100):.2f}%")

    # 3. 写入 Parquet 文件
    print("\n步骤3: 写入 Parquet 文件...")
    cleaned_lazy_df.collect().write_parquet(
        output_file,
        compression="zstd",  # 使用 ZSTD 压缩，压缩比高
        compression_level=6   # 中等压缩级别
    )

    # 记录结束时间
    end_time = time.time()
    total_duration = end_time - start_time

    # 4. 性能验证与文件体积对比
    print("\n步骤4: 性能验证与文件体积对比...")

    # 获取文件大小
    input_size = os.path.getsize(input_file)
    output_size = os.path.getsize(output_file)
    compression_ratio = input_size / output_size if output_size > 0 else 0

    print(f"\n=== 性能统计 ===")
    print(f"总运行时长: {total_duration:.2f} 秒")
    print(f"处理速度: {cleaned_count / total_duration:,.0f} 行/秒")

    print(f"\n=== 文件体积对比 ===")
    print(f"原始文件 (CSV): {input_size / 1024 / 1024:.2f} MB")
    print(f"清洗文件 (Parquet): {output_size / 1024 / 1024:.2f} MB")
    print(f"压缩比: {compression_ratio:.2f}:1")
    print(f"节省空间: {(1 - output_size / input_size) * 100:.1f}%")


    # 显示 event_type 标准化统计
    print(f"\n=== Event Type 标准化统计 ===")
    event_stats = cleaned_lazy_df.group_by("event_type").agg(
        pl.len().alias("count")
    ).sort("count", descending=True).collect()
    print(event_stats)

    print(f"\n数据清洗流水线完成！")

if __name__ == "__main__":
    try:
        # 检查 Polars 是否已安装
        import polars as pl
        print(f"Polars 版本: {pl.__version__}")

        # 运行清洗流水线

        clean_data_pipeline()

    except ImportError:
        print("错误: 未安装 Polars 库")
        print("请运行: pip install polars")
        exit(1)
    except Exception as e:
        print(f"错误: {e}")
        exit(1)