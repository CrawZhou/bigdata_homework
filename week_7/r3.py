"""
任务三：端到端打标流水线 -- 从数据到智能
Producer-Consumer管道 + 模型推理 + 结果持久化
"""
import pandas as pd
import numpy as np
import csv
import time
import joblib
import os
import threading
from queue import Queue
from sklearn.preprocessing import LabelEncoder

# 路径配置
MODEL_PATH = r'D:\VScode python\bigdata\week_7\model.pkl'
DATA_PATH = r'D:\VScode python\bigdata\week_2\UserBehavior.csv'
OUTPUT_PATH = r'D:\VScode python\bigdata\week_7\scored_events.csv'

COLUMNS = ['user_id', 'item_id', 'category_id', 'behavior_type', 'timestamp']

# 全局变量
event_queue = Queue(maxsize=10000)
model = None
is_running = True

# LabelEncoder缓存（用于编码user_id, item_id, category_id）
encoders = {
    'user_id': None,
    'item_id': None,
    'category_id': None
}

def load_model_and_encoders():
    """加载模型和LabelEncoder"""
    global model, encoders

    print("[初始化] 加载模型...")
    model = joblib.load(MODEL_PATH)
    print("[初始化] 模型加载完成")

    # 预训练LabelEncoder（使用数据的唯一值）
    print("[初始化] 训练LabelEncoder...")
    df_sample = pd.read_csv(DATA_PATH, header=None, names=COLUMNS, nrows=100000)
    df_sample = df_sample[df_sample['behavior_type'].isin(['pv', 'fav', 'buy', 'cart', 'comment'])]

    for col in ['user_id', 'item_id', 'category_id']:
        le = LabelEncoder()
        le.fit(df_sample[col].astype(str))
        encoders[col] = le

    print("[初始化] LabelEncoder训练完成")

def producer(produce_rate=100, total_events=500):
    """
    Producer：从CSV逐行读取数据，推入队列
    :param produce_rate: 每秒生产事件数
    :param total_events: 总事件数
    """
    print(f"\n[Producer] 启动生产者 (速率: {produce_rate}/s, 总数: {total_events})")

    reader = pd.read_csv(DATA_PATH, header=None, names=COLUMNS, chunksize=1)
    produced = 0
    start_time = time.time()

    for chunk in reader:
        if produced >= total_events:
            break

        # 过滤有效数据
        if chunk['behavior_type'].iloc[0] not in ['pv', 'fav', 'buy', 'cart', 'comment']:
            continue

        # 转为字典格式
        row = chunk.iloc[0]
        event = {
            'user_id': str(row['user_id']),
            'item_id': str(row['item_id']),
            'category_id': str(row['category_id']),
            'behavior_type': str(row['behavior_type']),
            'timestamp': str(row['timestamp'])
        }

        event_queue.put(event)
        produced += 1

        # 限速
        if produced % produce_rate == 0:
            time.sleep(1)

        if produced % 100 == 0:
            print(f"[Producer] 已生产 {produced}/{total_events} 事件")

    print(f"[Producer] 生产完成，共 {produced} 事件，耗时 {time.time() - start_time:.2f}s")
    return produced

def extract_features(event):
    """
    特征提取：从事件字典转换为模型输入格式
    类型转换 + 特征衍生
    """
    try:
        # 类型转换：字符串 -> 整数
        user_id = int(event['user_id'])
        item_id = int(event['item_id'])
        category_id = int(event['category_id'])
        timestamp = int(event['timestamp'])

        # 特征衍生：从timestamp提取hour和dayofweek
        dt = pd.to_datetime(timestamp, unit='s')
        hour = dt.hour
        dayofweek = dt.dayofweek

        # 行为类型编码
        behavior_type = event['behavior_type']
        behavior_map = {'pv': 0, 'fav': 1, 'buy': 2, 'cart': 3, 'comment': 4}
        behavior_encoded = behavior_map.get(behavior_type, 0)

        # 对user_id, item_id, category_id进行编码
        try:
            user_encoded = encoders['user_id'].transform([str(user_id)])[0]
        except:
            user_encoded = 0

        try:
            item_encoded = encoders['item_id'].transform([str(item_id)])[0]
        except:
            item_encoded = 0

        try:
            category_encoded = encoders['category_id'].transform([str(category_id)])[0]
        except:
            category_encoded = 0

        # 构建特征DataFrame（Pipeline要求DataFrame输入）
        features = pd.DataFrame([{
            'user_id': user_encoded,
            'item_id': item_encoded,
            'category_id': category_encoded,
            'hour': hour,
            'dayofweek': dayofweek,
            'behavior_type_encoded': behavior_encoded
        }])

        return features

    except Exception as e:
        raise ValueError(f"特征提取失败: {e}")

def consumer(scored_count=500):
    """
    Consumer：从队列获取事件，进行推理，结果持久化
    :param scored_count: 目标处理数量
    """
    global is_running

    print(f"\n[Consumer] 启动消费者 (目标: {scored_count} 条)")

    scored = 0
    positive_count = 0
    probability_sum = 0.0
    start_time = time.time()

    # 打开输出文件（追加模式）
    output_file = open(OUTPUT_PATH, 'w', newline='', encoding='utf-8')
    csv_writer = None

    while scored < scored_count:
        try:
            # 从队列获取事件（带超时）
            try:
                event = event_queue.get(timeout=5)
            except:
                # 队列为空且超时
                if event_queue.empty() and scored > 0:
                    print("[Consumer] 队列已空，处理完成")
                    break
                continue

            # 异常容错：保护推理逻辑
            try:
                # 特征提取
                features = extract_features(event)

                # 模型推理
                predicted_label = int(model.predict(features)[0])
                buy_probability = float(model.predict_proba(features)[0][1])

                # 结果追加到原始事件
                event['predicted_label'] = predicted_label
                event['buy_probability'] = buy_probability

                # 持久化到CSV
                if csv_writer is None:
                    csv_writer = csv.DictWriter(output_file, fieldnames=list(event.keys()))
                    csv_writer.writeheader()

                csv_writer.writerow(event)

                # 统计
                scored += 1
                if predicted_label == 1:
                    positive_count += 1
                probability_sum += buy_probability

                # 终端展示（每10条打印一次）
                if scored <= 10 or scored % 50 == 0:
                    print(f"[Consumer] [{scored:4d}] {event['behavior_type']:8s} -> "
                          f"label={predicted_label}, prob={buy_probability:.4f} | "
                          f"uid={event['user_id']}, iid={event['item_id']}")

            except Exception as e:
                # 单条坏数据不影响整体处理
                print(f"[Consumer] 推理异常 (已跳过): {e}")
                continue

        except KeyboardInterrupt:
            print("\n[Consumer] 收到中断信号")
            break

    # 关闭文件
    output_file.close()

    elapsed = time.time() - start_time

    # 打印统计结果
    print(f"\n[Consumer] 处理完成:")
    print(f"  总处理数: {scored}")
    print(f"  耗时: {elapsed:.2f}s")
    print(f"  吞吐量: {scored/elapsed:.2f} 条/秒")
    print(f"  正样本(预测购买)数: {positive_count} ({positive_count/scored*100:.2f}%)")
    print(f"  平均购买概率: {probability_sum/scored:.4f}")

    # 保存统计报告
    report = f"""
================================================================================
                        端到端打标流水线实验报告
================================================================================

1. 处理统计
--------------------------------------------------------------------------------
   总处理数: {scored}
   耗时: {elapsed:.2f} 秒
   吞吐量: {scored/elapsed:.2f} 条/秒

2. 打标结果分布
--------------------------------------------------------------------------------
   正样本(预测购买)数量: {positive_count}
   正样本占比: {positive_count/scored*100:.2f}%
   平均购买概率: {probability_sum/scored:.4f}

3. 输出文件
--------------------------------------------------------------------------------
   {OUTPUT_PATH}

================================================================================
"""

    report_path = r'D:\VScode python\bigdata\week_7\pipeline_report.txt'
    with open(report_path, 'w', encoding='utf-8') as f:
        f.write(report)

    print(f"\n实验报告已保存到: {report_path}")

    return scored, positive_count, probability_sum

def main():
    """主函数"""
    print("=" * 60)
    print("任务三：端到端打标流水线")
    print("=" * 60)

    # 检查模型文件
    if not os.path.exists(MODEL_PATH):
        print(f"错误：模型文件不存在 {MODEL_PATH}")
        print("请先运行 r1.py 生成模型文件")
        return

    # 加载模型和编码器
    load_model_and_encoders()

    # 配置参数
    PRODUCE_RATE = 100  # 每秒生产速率
    TOTAL_EVENTS = 500  # 总事件数

    # 启动Producer
    producer_thread = threading.Thread(
        target=producer,
        args=(PRODUCE_RATE, TOTAL_EVENTS)
    )
    producer_thread.start()

    # 等待队列有一定数据
    time.sleep(2)

    # 启动Consumer
    scored, positive, prob_sum = consumer(scored_count=TOTAL_EVENTS)

    # 等待Producer结束
    producer_thread.join()

    # 显示输出文件前10行
    print("\n" + "=" * 60)
    print("scored_events.csv 前10行:")
    print("=" * 60)

    if os.path.exists(OUTPUT_PATH):
        df_output = pd.read_csv(OUTPUT_PATH, nrows=10)
        print(df_output.to_string())

    print("\n" + "=" * 60)
    print("任务三完成！")
    print("=" * 60)

if __name__ == '__main__':
    main()
