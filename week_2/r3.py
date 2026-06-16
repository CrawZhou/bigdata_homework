
'''
import duckdb
import time

start = time.time()

# user_id先按字符串读取，兼容空字符串/非数字异常
query = """
SELECT
    -- 统计user_id异常值（Null/空字符串/非数字）
    SUM(CASE 
        WHEN user_id IS NULL OR user_id = '' OR NOT user_id ~ '^[0-9]+$' 
        THEN 1 ELSE 0 
    END) AS user_id_abnormal_count,
    
    -- 统计behavior_type缺失值（Null/空字符串）
    SUM(CASE 
        WHEN behavior_type IS NULL OR behavior_type = '' 
        THEN 1 ELSE 0 
    END) AS behavior_type_null_count,
    
    -- 总行数
    COUNT(*) AS total_rows
FROM read_csv_auto(
    'UserBehavior.csv',
    columns = {
        'user_id': 'VARCHAR',  
        'item_id': 'INTEGER',
        'category_id': 'INTEGER',
        'behavior_type': 'VARCHAR',
        'timestamp': 'INTEGER'
    },
    header = false  
)
"""

result = duckdb.query(query).df()
print("缺失值/异常值探查结果：")
print(result)
print(f"查询耗时: {time.time() - start:.2f} 秒")
'''

'''
import duckdb
import time

start = time.time()

# 提取timestamp极值、转换为可读日期、检测1970年异常
query = """
WITH raw_data AS (
    SELECT
        timestamp,
        -- 将Unix时间戳（秒）转换为可读日期时间
        TO_TIMESTAMP(timestamp) AS behavior_datetime,
        -- 提取年份
        EXTRACT(YEAR FROM TO_TIMESTAMP(timestamp)) AS behavior_year,
        -- 判定是否为1970年异常（Unix时间戳归零）
        CASE WHEN EXTRACT(YEAR FROM TO_TIMESTAMP(timestamp)) = 1970 THEN 1 ELSE 0 END AS is_1970_error
    FROM read_csv_auto(
        'UserBehavior.csv',
        columns = {
            'user_id': 'INTEGER',
            'item_id': 'INTEGER',
            'category_id': 'INTEGER',
            'behavior_type': 'VARCHAR',
            'timestamp': 'INTEGER'
        },
        header = false
    )
)
SELECT
    -- 时间戳极值
    MIN(timestamp) AS min_timestamp,
    MAX(timestamp) AS max_timestamp,
    -- 可读日期极值
    MIN(behavior_datetime) AS min_datetime,
    MAX(behavior_datetime) AS max_datetime,
    -- 主要年份（取出现次数最多的年份）
    MODE(behavior_year) AS main_year,
    -- 1970年异常行数
    SUM(is_1970_error) AS error_1970_count
FROM raw_data
"""

result = duckdb.query(query).df()
print("时间异常诊断结果：")
print(result)
print(f"查询耗时: {time.time() - start:.2f} 秒")
'''


'''
import duckdb
import time

start = time.time()

# 统计独立访客数（UV）
query = """
SELECT
    COUNT(DISTINCT user_id) AS unique_user_count  -- 去重统计user_id数量
FROM read_csv_auto(
    'UserBehavior.csv',
    columns = {
        'user_id': 'INTEGER',
        'item_id': 'INTEGER',
        'category_id': 'INTEGER',
        'behavior_type': 'VARCHAR',
        'timestamp': 'INTEGER'
    },
    header = false
)
"""

result = duckdb.query(query).df()
print("独立访客（UV）统计结果：")
print(f"独立用户数：{result['unique_user_count'].iloc[0]}")
print(f"查询耗时: {time.time() - start:.2f} 秒")
'''

import duckdb
import time

start = time.time()

# 统计PV/Buy的24小时频次分布，找出购买高峰
query = """
WITH hour_data AS (
    SELECT
        -- 提取24小时制小时数（0-23）
        EXTRACT(HOUR FROM TO_TIMESTAMP(timestamp)) AS hour_of_day,
        behavior_type
    FROM read_csv_auto(
        'UserBehavior.csv',
        columns = {
            'user_id': 'INTEGER',
            'item_id': 'INTEGER',
            'category_id': 'INTEGER',
            'behavior_type': 'VARCHAR',
            'timestamp': 'INTEGER'
        },
        header = false
    )
    -- 仅保留PV和Buy行为
    WHERE behavior_type IN ('pv', 'buy')
),
hour_stats AS (
    SELECT
        hour_of_day,
        -- 统计PV频次
        SUM(CASE WHEN behavior_type = 'pv' THEN 1 ELSE 0 END) AS pv_count,
        -- 统计Buy频次
        SUM(CASE WHEN behavior_type = 'buy' THEN 1 ELSE 0 END) AS buy_count
    FROM hour_data
    GROUP BY hour_of_day
    ORDER BY hour_of_day
),
buy_peak AS (
    -- 找出购买高峰小时（若有多个同峰值，取最小小时）
    SELECT hour_of_day AS buy_peak_hour
    FROM hour_stats
    WHERE buy_count = (SELECT MAX(buy_count) FROM hour_stats)
    LIMIT 1
)
SELECT
    hs.*,
    bp.buy_peak_hour
FROM hour_stats hs, buy_peak bp
ORDER BY hs.hour_of_day
"""

result = duckdb.query(query).df()
print("24小时PV/Buy频次分布：")
print(result)
print(f"\n购买高峰小时：{result['buy_peak_hour'].iloc[0]} 点")
print(f"查询耗时: {time.time() - start:.2f} 秒")

