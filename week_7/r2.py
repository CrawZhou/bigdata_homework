"""
任务二：模型加载策略 -- 初始化隔离原则
对比循环外一次性加载 vs 循环内反复加载的性能差距
"""
import pandas as pd
import numpy as np
import time
import joblib
import os

# 路径配置
MODEL_PATH = r'D:\VScode python\bigdata\week_7\model.pkl'
DATA_PATH = r'D:\VScode python\bigdata\week_2\UserBehavior.csv'

COLUMNS = ['user_id', 'item_id', 'category_id', 'behavior_type', 'timestamp']

def load_model_once():
    """加载模型（供方案A使用）"""
    return joblib.load(MODEL_PATH)

def prepare_test_data(n_samples=100):
    """准备测试数据"""
    print("准备测试数据...")

    # 读取数据
    df = pd.read_csv(DATA_PATH, header=None, names=COLUMNS, nrows=50000)

    # 过滤有效数据
    df = df[df['behavior_type'].isin(['pv', 'fav', 'buy', 'cart', 'comment'])]

    # 采样
    df = df.sample(n=min(n_samples, len(df)), random_state=42).reset_index(drop=True)

    # 提取特征
    from sklearn.preprocessing import LabelEncoder
    df['hour'] = pd.to_datetime(df['timestamp'], unit='s').dt.hour
    df['dayofweek'] = pd.to_datetime(df['timestamp'], unit='s').dt.dayofweek

    behavior_encoder = LabelEncoder()
    df['behavior_type_encoded'] = behavior_encoder.fit_transform(df['behavior_type'].astype(str))

    # 编码类别特征
    for col in ['user_id', 'item_id', 'category_id']:
        le = LabelEncoder()
        df[col] = le.fit_transform(df[col].astype(str))

    feature_cols = ['user_id', 'item_id', 'category_id', 'hour', 'dayofweek', 'behavior_type_encoded']
    X = df[feature_cols].values

    print(f"测试数据准备完成: {len(X)} 条样本")
    return X

def solution_a_loaded_outside_loop(model, X):
    """
    方案A（正确做法）：循环外一次性加载模型
    模型在循环外加载，常驻内存
    """
    print("\n" + "=" * 60)
    print("方案A：循环外一次性加载模型")
    print("=" * 60)

    predictions = []
    start_time = time.perf_counter()

    # 模型已在循环外加载，这里直接使用
    for i in range(len(X)):
        pred = model.predict(X[i:i+1])[0]
        predictions.append(pred)

    end_time = time.perf_counter()
    total_time = end_time - start_time

    print(f"处理样本数: {len(X)}")
    print(f"总耗时: {total_time:.4f} 秒")
    print(f"平均每条耗时: {total_time/len(X)*1000:.4f} 毫秒")

    return total_time, predictions

def solution_b_loaded_inside_loop(X):
    """
    方案B（错误做法）：循环内反复加载模型
    每处理一条数据就重新从磁盘加载模型
    """
    print("\n" + "=" * 60)
    print("方案B：循环内反复加载模型")
    print("=" * 60)

    predictions = []
    start_time = time.perf_counter()

    # 每处理一条数据就重新加载模型
    for i in range(len(X)):
        model = joblib.load(MODEL_PATH)  # 每次循环都从磁盘加载！
        pred = model.predict(X[i:i+1])[0]
        predictions.append(pred)

    end_time = time.perf_counter()
    total_time = end_time - start_time

    print(f"处理样本数: {len(X)}")
    print(f"总耗时: {total_time:.4f} 秒")
    print(f"平均每条耗时: {total_time/len(X)*1000:.4f} 毫秒")

    return total_time, predictions

def compare_and_analyze(time_a, time_b):
    """对比分析两种方案"""
    print("\n" + "=" * 60)
    print("性能对比分析")
    print("=" * 60)

    ratio = time_b / time_a if time_a > 0 else float('inf')

    print(f"\n{'指标':<20} {'方案A(正确)':<15} {'方案B(错误)':<15}")
    print("-" * 50)
    print(f"{'总耗时(秒)':<20} {time_a:<15.4f} {time_b:<15.4f}")
    print(f"{'加速比':<20} {'1.00x':<15} {f'{ratio:.2f}x':<15}")

    print(f"\n方案B 比 方案A 慢 {ratio:.2f} 倍")

    print("\n" + "=" * 60)
    print("性能差距本质原因分析")
    print("=" * 60)

    analysis = """
    1. 磁盘I/O延迟：
       - 方案B每次循环都从磁盘读取model.pkl文件
       - 磁盘I/O操作耗时远高于内存访问（通常慢100-1000倍）
       - 100次磁盘读取累积造成巨大开销

    2. 对象序列化/反序列化开销：
       - joblib.load() 需要将pickle文件反序列化为Python对象
       - 包括模型参数、Pipeline结构、依赖对象等的重建
       - 这个过程涉及大量的计算和内存分配

    3. 内存分配与回收：
       - 方案B每次循环都会创建新的模型对象
       - 旧对象成为垃圾等待GC回收
       - 频繁的内存分配和GC造成性能下降
       - 内存碎片化可能进一步影响性能

    4. CPU缓存失效：
       - 方案A的模型常驻CPU缓存
       - 方案B每次都重新加载，缓存命中率极低

    结论：在生产环境中，必须将模型加载置于初始化阶段（循环外），
          确保模型只加载一次并常驻内存。
    """
    print(analysis)

    return ratio

def main():
    """主函数"""
    print("=" * 60)
    print("任务二：模型加载策略 -- 初始化隔离原则")
    print("=" * 60)

    # 检查模型文件是否存在
    if not os.path.exists(MODEL_PATH):
        print(f"错误：模型文件不存在 {MODEL_PATH}")
        print("请先运行 r1.py 生成模型文件")
        return

    # 准备测试数据
    X = prepare_test_data(n_samples=100)

    # 方案A：循环外一次性加载模型
    model = load_model_once()
    time_a, preds_a = solution_a_loaded_outside_loop(model, X)

    # 方案B：循环内反复加载模型
    time_b, preds_b = solution_b_loaded_inside_loop(X)

    # 对比分析
    ratio = compare_and_analyze(time_a, time_b)

    # 验证两种方案结果一致
    print("\n" + "=" * 60)
    print("结果一致性验证")
    print("=" * 60)
    matches = sum([1 for a, b in zip(preds_a, preds_b) if a == b])
    print(f"预测结果一致数: {matches}/{len(preds_a)}")

    # 保存实验结果
    report = f"""
================================================================================
                        模型加载策略实验报告
================================================================================

实验目的：对比"循环外一次性加载"与"循环内反复加载"的性能差距

实验设置：
- 测试样本数：100条
- 模型文件：{MODEL_PATH}
- 模型文件大小：{os.path.getsize(MODEL_PATH) / (1024*1024):.2f} MB

实验结果：
--------------------------------------------------------------------------------
                    方案A(循环外加载)    方案B(循环内加载)
--------------------------------------------------------------------------------
总耗时(秒)           {time_a:<20.4f} {time_b:<20.4f}
平均每条(毫秒)       {time_a/100*1000:<20.4f} {time_b/100*1000:<20.4f}
--------------------------------------------------------------------------------

性能分析：
- 方案B比方案A慢 {ratio:.2f} 倍

原因分析：
1. 磁盘I/O延迟：方案B每次循环都从磁盘读取模型文件，磁盘I/O耗时远高于内存访问
2. 对象反序列化开销：joblib.load()需要将pickle文件反序列化为Python对象，涉及大量计算
3. 内存分配与回收：每次循环创建新模型对象，旧对象等待GC回收，造成性能下降
4. CPU缓存失效：方案B缓存命中率极低，每次都需重新加载

结论：生产环境中必须将模型加载置于初始化阶段，确保模型只加载一次。

================================================================================
"""

    report_path = r'D:\VScode python\bigdata\week_7\load_strategy_report.txt'
    with open(report_path, 'w', encoding='utf-8') as f:
        f.write(report)

    print(f"\n实验报告已保存到: {report_path}")

    print("\n" + "=" * 60)
    print("任务二完成！")
    print("=" * 60)

if __name__ == '__main__':
    main()
