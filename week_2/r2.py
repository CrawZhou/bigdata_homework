'''
import pandas as pd
import time
start = time.time()
# 🚧 警告：此语句并⾮按需读取，它会直接将全量数据载⼊内存解析。耗时极⻓且极易导致内核崩溃（OOM）
# 如果你的内存不⾜ 16GB，运⾏超过 3 分钟或内存即将打满，强烈建议⼿动强⾏中断（Interrupt Kernel）
columns = ['user_id', 'item_id', 'category_id', 'behavior_type', 'timestamp']

df = pd.read_csv(
    'UserBehavior.csv',
    header=None,  
    names=columns
)
# 注：即使你只是想看 df.head()，也必须等上⾯那句全量加载跑完才能执⾏。
print(df.columns)           # 查看所有列名
print(df.head())              # 查看前几行数据
print(df['behavior_type'].value_counts())
print(f"Pandas 耗时: {time.time() - start:.2f} 秒")
'''

# DuckDB 的核外查询示例 (请在使⽤时体会其秒级响应)：
import duckdb
import time

start = time.time()

query = """
SELECT behavior_type, COUNT(*) as count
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
GROUP BY behavior_type
"""

# 执行查询并转为DataFrame
result = duckdb.query(query).df()
print(result)
print(f"DuckDB 耗时: {time.time() - start:.2f} 秒")