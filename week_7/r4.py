"""
任务四：Micro-Batch优化 -- 从逐条推理到批量打标
对比逐条推理与Micro-Batch推理的吞吐量差异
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
OUTPUT_PATH = r'D:\VScode python\bigdata\week_7\scored_events_microbatch.csv'

COLUMNS = ['user_id', 'item_id', 'category_id', 'behavior_type', 'timestamp']

# 全局变量
event_queue = Queue(maxsize=10000)
model = None
is_running = True

# 配置参数
BATCH_SIZE = 32        # Micro-Batch大小
BATCH_TIMEOUT = 2.0     # 超时时间（秒）

# LabelEncoder缓存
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

    print("[初始化] 训练LabelEncoder...")
    df_sample = pd.read_csv(DATA_PATH, header=None, names=COLUMNS, nrows=100000)
    df_sample = df_sample[df_sample['behavior_type'].isin(['pv', 'fav', 'buy', 'cart', 'comment'])]

    for col in ['user_id', 'item_id', 'category_id']:
        le = LabelEncoder()
        le.fit(df_sample[col].astype(str))
        encoders[col] = le

    print("[初始化] LabelEncoder训练完成")

def extract_features(event):
    """特征提取：单条事件转换为模型输入格式"""
    try:
        user_id = int(event['user_id'])
        item_id = int(event['item_id'])
        category_id = int(event['category_id'])
        timestamp = int(event['timestamp'])

        dt = pd.to_datetime(timestamp, unit='s')
        hour = dt.hour
        dayofweek = dt.dayofweek

        behavior_type = event['behavior_type']
        behavior_map = {'pv': 0, 'fav': 1, 'buy': 2, 'cart': 3, 'comment': 4}
        behavior_encoded = behavior_map.get(behavior_type, 0)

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

        return {
            'user_id': user_encoded,
            'item_id': item_encoded,
            'category_id': category_encoded,
            'hour': hour,
            'dayofweek': dayofweek,
            'behavior_type_encoded': behavior_encoded,
            'original_event': event
        }

    except Exception as e:
        raise ValueError(f"特征提取失败: {e}")

def extract_features_batch(events):
    """特征提取：批量事件转换为DataFrame"""
    features_list = []
    original_events = []

    for event in events:
        try:
            user_id = int(event['user_id'])
            item_id = int(event['item_id'])
            category_id = int(event['category_id'])
            timestamp = int(event['timestamp'])

            dt = pd.to_datetime(timestamp, unit='s')
            hour = dt.hour
            dayofweek = dt.dayofweek

            behavior_type = event['behavior_type']
            behavior_map = {'pv': 0, 'fav': 1, 'buy': 2, 'cart': 3, 'comment': 4}
            behavior_encoded = behavior_map.get(behavior_type, 0)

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

            features_list.append({
                'user_id': user_encoded,
                'item_id': item_encoded,
                'category_id': category_encoded,
                'hour': hour,
                'dayofweek': dayofweek,
                'behavior_type_encoded': behavior_encoded
            })
            original_events.append(event)

        except Exception:
            continue

    if not features_list:
        return None, []

    return pd.DataFrame(features_list), original_events

def microbatch_consumer(scored_count=1000):
    """
    Micro-Batch消费者：从队列累积数据，批量推理
    """
    global is_running

    print(f"\n[MicroBatch Consumer] 启动 (BATCH_SIZE={BATCH_SIZE}, TIMEOUT={BATCH_TIMEOUT}s)")

    scored = 0
    positive_count = 0
    probability_sum = 0.0
    batch_count = 0
    start_time = time.time()

    buffer = []  # 数据缓冲区
    buffer_start_time = time.time()

    output_file = open(OUTPUT_PATH, 'w', newline='', encoding='utf-8')
    csv_writer = None

    while scored < scored_count:
        try:
            # 尝试从队列获取数据（带超时）
            try:
                event = event_queue.get(timeout=0.1)
                buffer.append(event)
            except:
                pass

            # 检查是否满足发送条件
            current_time = time.time()
            time_elapsed = current_time - buffer_start_time

            should_process = (
                len(buffer) >= BATCH_SIZE or  # 缓冲区满
                (len(buffer) > 0 and time_elapsed >= BATCH_TIMEOUT)  # 超时
            )

            if should_process and buffer:
                batch_count += 1
                batch_start = time.time()

                # 批量特征提取
                features_df, original_events = extract_features_batch(buffer)

                if features_df is not None and len(features_df) > 0:
                    # 批量推理
                    predictions = model.predict(features_df)
                    probas = model.predict_proba(features_df)

                    # 处理结果
                    for i, (pred, prob, orig_event) in enumerate(zip(predictions, probas, original_events)):
                        orig_event['predicted_label'] = int(pred)
                        orig_event['buy_probability'] = float(prob[1])

                        if csv_writer is None:
                            csv_writer = csv.DictWriter(output_file, fieldnames=list(orig_event.keys()))
                            csv_writer.writeheader()
                        csv_writer.writerow(orig_event)

                        scored += 1
                        if pred == 1:
                            positive_count += 1
                        probability_sum += float(prob[1])

                    batch_time = time.time() - batch_start
                    print(f"[MicroBatch Consumer] 批次 #{batch_count:3d}: "
                          f"处理 {len(buffer)} 条, 耗时 {batch_time*1000:.1f}ms")

                # 重置缓冲区
                buffer = []
                buffer_start_time = time.time()

        except KeyboardInterrupt:
            print("\n[Consumer] 收到中断信号")
            break

    # 处理剩余数据
    if buffer:
        features_df, original_events = extract_features_batch(buffer)
        if features_df is not None and len(features_df) > 0:
            predictions = model.predict(features_df)
            probas = model.predict_proba(features_df)
            for pred, prob, orig_event in zip(predictions, probas, original_events):
                orig_event['predicted_label'] = int(pred)
                orig_event['buy_probability'] = float(prob[1])
                if csv_writer is None:
                    csv_writer = csv.DictWriter(output_file, fieldnames=list(orig_event.keys()))
                    csv_writer.writeheader()
                csv_writer.writerow(orig_event)
                scored += 1
                if pred == 1:
                    positive_count += 1
                probability_sum += float(prob[1])

    output_file.close()

    elapsed = time.time() - start_time

    print(f"\n[MicroBatch Consumer] 处理完成:")
    print(f"  总处理数: {scored}")
    print(f"  总批次: {batch_count}")
    print(f"  耗时: {elapsed:.2f}s")
    print(f"  吞吐量: {scored/elapsed:.2f} 条/秒")
    print(f"  正样本数: {positive_count} ({positive_count/scored*100:.2f}%)")
    print(f"  平均购买概率: {probability_sum/scored:.4f}")

    return scored, elapsed, batch_count

def producer(produce_rate=100, total_events=1000):
    """Producer"""
    print(f"\n[Producer] 启动生产者 (速率: {produce_rate}/s, 总数: {total_events})")

    reader = pd.read_csv(DATA_PATH, header=None, names=COLUMNS, chunksize=1)
    produced = 0

    for chunk in reader:
        if produced >= total_events:
            break

        if chunk['behavior_type'].iloc[0] not in ['pv', 'fav', 'buy', 'cart', 'comment']:
            continue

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

        if produced % produce_rate == 0:
            time.sleep(1)

        if produced % 200 == 0:
            print(f"[Producer] 已生产 {produced}/{total_events} 事件")

    print(f"[Producer] 生产完成，共 {produced} 事件")

def main():
    """主函数"""
    print("=" * 60)
    print("任务四：Micro-Batch优化")
    print("=" * 60)

    if not os.path.exists(MODEL_PATH):
        print(f"错误：模型文件不存在 {MODEL_PATH}")
        return

    load_model_and_encoders()

    # 启动Producer
    producer_thread = threading.Thread(target=producer, args=(200, 1000))
    producer_thread.start()

    time.sleep(2)

    # 运行Micro-Batch消费者
    scored, elapsed, batch_count = microbatch_consumer(scored_count=1000)

    producer_thread.join()

    # 显示输出文件
    print("\n" + "=" * 60)
    print("scored_events_microbatch.csv 前10行:")
    print("=" * 60)

    if os.path.exists(OUTPUT_PATH):
        df_output = pd.read_csv(OUTPUT_PATH, nrows=10)
        print(df_output.to_string())

    # 对比分析
    print("\n" + "=" * 60)
    print("Micro-Batch优化分析")
    print("=" * 60)

    analysis = f"""
    BATCH_TIMEOUT的工程意义：
    ---------------------------------------------------------------------------
    BATCH_TIMEOUT确保在低流量场景下，积压的事件不会无限延迟处理。

    如果去掉BATCH_TIMEOUT（只按BATCH_SIZE触发）：
    - 低流量时，队列数据流速慢，buffer长时间无法攒满BATCH_SIZE条
    - 事件会被无限延迟，直到BATCH_SIZE凑满或队列关闭
    - 极端情况：只有1-2条数据时，永远无法被处理
    - 业务上可能导致：实时推荐变成"准实时"，实时风控失效

    吞吐量对比（1000条数据）：
    ---------------------------------------------------------------------------
    Micro-Batch配置: BATCH_SIZE={BATCH_SIZE}, BATCH_TIMEOUT={BATCH_TIMEOUT}s
    总耗时: {elapsed:.2f}秒
    吞吐量: {scored/elapsed:.2f}条/秒
    批次数: {batch_count}

    Micro-Batch适用场景分析：
    ---------------------------------------------------------------------------
    ✓ 可接受的场景（低延迟要求不严格）：
      - 推荐系统召回阶段：批量生成候选集，后续还有精排环节
      - 用户画像更新：统计类指标，允许分钟级延迟
      - 内容推荐：Feed流场景，用户滑动时已有内容在加载

    ✗ 不可接受的场景（实时性要求高）：
      - 金融风控实时拦截：每一笔交易都需要毫秒级决策
      - 欺诈检测：实时拒绝可疑交易
      - 异常检测：发现异常需立即告警
      - 实时竞价（RTB）：需要在100ms内完成决策

    结论：Micro-Batch适合对延迟有一定容忍度的场景，通过批量处理
          换取吞吐量提升；实时性要求高的场景应使用逐条推理。
    """

    print(analysis)

    report_path = r'D:\VScode python\bigdata\week_7\microbatch_report.txt'
    with open(report_path, 'w', encoding='utf-8') as f:
        f.write(f"""
================================================================================
                        Micro-Batch优化实验报告
================================================================================

1. Micro-Batch配置
--------------------------------------------------------------------------------
   BATCH_SIZE: {BATCH_SIZE}
   BATCH_TIMEOUT: {BATCH_TIMEOUT}秒

2. 处理结果
--------------------------------------------------------------------------------
   总处理数: {scored}
   总批次: {batch_count}
   耗时: {elapsed:.2f}秒
   吞吐量: {scored/elapsed:.2f}条/秒

3. BATCH_TIMEOUT工程意义
--------------------------------------------------------------------------------
   BATCH_TIMEOUT确保在低流量场景下，积压的事件不会无限延迟处理。

   如果去掉BATCH_TIMEOUT（只按BATCH_SIZE触发）：
   - 低流量时，事件会被无限延迟
   - 极端情况：只有少量数据时永远无法被处理
   - 导致实时推荐变"准实时"，实时风控失效

4. Micro-Batch适用场景
--------------------------------------------------------------------------------
   ✓ 可接受：推荐系统召回、用户画像更新、内容推荐
   ✗ 不可接受：金融风控实时拦截、欺诈检测、异常检测、实时竞价

================================================================================
""")

    print(f"\n实验报告已保存到: {report_path}")

    print("\n" + "=" * 60)
    print("任务四完成！")
    print("=" * 60)

if __name__ == '__main__':
    main()
