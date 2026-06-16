import duckdb
import os
import shutil
import time

CSV_ABS_PATH = "D:/VScode python/bigdata/week_2/UserBehavior.csv"
OUTPUT_DIR = "clean_data_partitioned"


start = time.time()

# ====================== 2. 核心逻辑：清洗+分区导出 ======================
# 1. 建立全新DuckDB内存连接
conn = duckdb.connect(':memory:')

# 2. 分步执行SQL（拆分COPY为CREATE TABLE + COPY，规避单行字符串解析问题）
# 第一步：创建清洗后的临时表
create_clean_table_sql = f"""
CREATE TEMP TABLE clean_data AS
SELECT
    TRY_CAST(user_id AS VARCHAR) AS user_id,
    item_id,
    category_id,
    behavior_type,
    timestamp
FROM read_csv_auto(
    '{CSV_ABS_PATH}',
    columns = {{
        'user_id': 'VARCHAR',
        'item_id': 'INTEGER',
        'category_id': 'INTEGER',
        'behavior_type': 'VARCHAR',
        'timestamp': 'INTEGER'
    }},
    header = false
)
WHERE EXTRACT(YEAR FROM TO_TIMESTAMP(timestamp)) != 1970
AND behavior_type IS NOT NULL 
AND behavior_type != '';
"""
conn.execute(create_clean_table_sql)

# 第二步：将临时表按behavior_type分区导出为Parquet
export_parquet_sql = f"""
COPY clean_data
TO '{OUTPUT_DIR}'
(
    FORMAT PARQUET,
    PARTITION_BY (behavior_type),
    OVERWRITE_OR_IGNORE 1,
    COMPRESSION 'SNAPPY'
);
"""
conn.execute(export_parquet_sql)

# ====================== 3. 统计分区信息 ======================
def calculate_partition_total_size(partition_dir):
    """计算单个分区目录下所有Parquet文件的总大小（MB）"""
    total_size = 0
    for root, _, files in os.walk(partition_dir):
        for file in files:
            if file.endswith('.parquet'):
                file_path = os.path.join(root, file)
                total_size += os.path.getsize(file_path)
    return round(total_size / 1024 / 1024, 2)

# 统计各分区数据量
partition_stats = conn.execute("""
SELECT behavior_type, COUNT(*) AS row_count 
FROM clean_data 
GROUP BY behavior_type 
ORDER BY row_count DESC;
""").df()

# 计算原始CSV文件大小
original_csv_size = round(os.path.getsize(CSV_ABS_PATH) / 1024 / 1024, 2) if os.path.exists(CSV_ABS_PATH) else 0

# ====================== 4. 输出结果 ======================
print("="*50)
print("✅ 数据清洗&分区导出完成")
print("="*50)
print(f"总耗时：{time.time() - start:.2f} 秒")
print(f"原始CSV文件大小：{original_csv_size} MB")
print("\n📊 各行为类型分区统计：")
print("-"*40)
for _, row in partition_stats.iterrows():
    bt = row['behavior_type']
    bt_dir = os.path.join(OUTPUT_DIR, f"behavior_type={bt}")
    bt_size = calculate_partition_total_size(bt_dir)
    print(f"行为类型：{bt}")
    print(f"  - 数据行数：{row['row_count']:,}")
    print(f"  - 分区总大小：{bt_size} MB")
    print("-"*40)

# 打印分区目录结构
print("\n📁 分区目录结构：")
for root, dirs, _ in os.walk(OUTPUT_DIR):
    level = root.replace(OUTPUT_DIR, '').count(os.sep)
    indent = '  ' * level
    print(f"{indent}{os.path.basename(root)}/")
    if level == 1:  # 仅展示一级分区目录
        break

# 关闭连接
conn.close()
