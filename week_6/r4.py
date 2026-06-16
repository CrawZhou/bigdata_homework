import time
import threading
import queue
import signal
import sys
import csv
import os
import random
from datetime import datetime
from collections import defaultdict
import numpy as np
import pandas as pd
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler, OneHotEncoder
from sklearn.compose import ColumnTransformer

# ====================== 任务四完整修复代码 ======================
# 实验六 Task 4：Pipeline预演
# Producer 从 user_behavior_100M.csv 逐行流式读取
# Consumer 嵌入 sklearn Pipeline（离线Fit + 在线Transform）
# 打印每条数据的原始特征 vs 标准化/编码后特征

class BackpressureManager:
    def __init__(self, max_buffer_size=200):
        self.max_buffer_size = max_buffer_size
        self.HIGH = 0.85
        self.LOW = 0.30
        self.backpressure_active = False
        if max_buffer_size == float('inf'):
            self.buffer = queue.Queue()
        else:
            self.buffer = queue.Queue(maxsize=int(max_buffer_size))
        self.metrics = {'produced': 0, 'consumed': 0, 'dropped': 0, 'backpressure_activations': 0}

    def check_water_level(self):
        if self.max_buffer_size == float('inf'):
            return False
        size = self.buffer.qsize()
        load = size / self.max_buffer_size
        if load >= self.HIGH:
            if not self.backpressure_active:
                print(f"⚠️  Backpressure ACTIVATED | Load: {load:.1%}")
                self.backpressure_active = True
                self.metrics['backpressure_activations'] += 1
            return True
        elif load <= self.LOW and self.backpressure_active:
            print(f"✅ Backpressure RELEASED | Load: {load:.1%}")
            self.backpressure_active = False
            return False
        return self.backpressure_active


class StreamProducer:
    """任务四专用 Producer：从CSV逐行流式读取"""
    def __init__(self, bp_manager, csv_path=r"D:\VScode python\bigdata\week_2\UserBehavior.csv", events_per_second=50):
        self.bp_manager = bp_manager
        self.csv_path = csv_path
        self.events_per_second = events_per_second
        self.base_delay = 1.0 / events_per_second if events_per_second > 0 else 0.02
        self.running = False
        self.producer_thread = None
        self.csv_reader = None
        self.csv_file = None

    def start_csv_reader(self):
        if not os.path.exists(self.csv_path):
            print(f"❌ Error: {self.csv_path} not found!")
            sys.exit(1)
        self.csv_file = open(self.csv_path, 'r', encoding='utf-8')
        self.csv_reader = csv.DictReader(self.csv_file)
        print(f"📂 CSV streaming started: {self.csv_path} | Target rate: {self.events_per_second} events/sec")

    def generate_event(self):
        try:
            row = next(self.csv_reader)
            event = {
                'timestamp': float(row.get('timestamp', time.time())),  # 用CSV真实时间戳
                'datetime': datetime.now().isoformat(),
                'user_id': row.get('user_id', 'unknown'),
                'item_id': row.get('item_id', 'unknown'),
                'category_id': int(row.get('category_id', 0)),
                'behavior_type': row.get('behavior_type', 'view'),
                'session_id': row.get('session_id', f"sess_{int(time.time())}")
            }
            return event
        except StopIteration:
            print("✅ CSV file fully consumed.")
            self.running = False
            return None
        except Exception as e:
            print(f"CSV read error: {e}")
            return None

    def run(self):
        print("🚀 Starting CSV Stream Producer...")
        self.start_csv_reader()
        self.running = True
        while self.running:
            self.bp_manager.check_water_level()
            bp_active = self.bp_manager.backpressure_active

            event = self.generate_event()
            if event is None:
                break

            try:
                self.bp_manager.buffer.put(event, timeout=0.1)
                self.bp_manager.metrics['produced'] += 1
                if self.bp_manager.metrics['produced'] % 500 == 0:
                    print(f"📈 Produced {self.bp_manager.metrics['produced']} events from CSV")
            except queue.Full:
                self.bp_manager.metrics['dropped'] += 1

            time.sleep(self.base_delay)

    def start(self):
        self.producer_thread = threading.Thread(target=self.run)
        self.producer_thread.daemon = True
        self.producer_thread.start()

    def stop(self):
        self.running = False
        if self.producer_thread:
            self.producer_thread.join(timeout=2)
        if self.csv_file:
            self.csv_file.close()


class StreamConsumer:
    """任务四专用 Consumer：嵌入 sklearn Pipeline 在线预处理"""
    def __init__(self, bp_manager, processing_delay=0.01, consumer_id=1, preprocess_pipe=None):
        self.bp_manager = bp_manager
        self.processing_delay = processing_delay
        self.consumer_id = consumer_id
        self.preprocess_pipe = preprocess_pipe
        self.running = False
        self.consumer_thread = None
        self.print_count = 0  # 控制打印频率

    def extract_features(self, event):
        return {
            'category_id': float(event.get('category_id', 0)),
            'timestamp': float(event.get('timestamp', time.time())),
            'behavior_type': event.get('behavior_type', 'view')
        }

    def run(self):
        print(f"⚡ Consumer #{self.consumer_id} started with Pipeline")
        self.running = True
        while self.running:
            try:
                event = self.bp_manager.buffer.get(timeout=0.5)
                raw_features = self.extract_features(event)

                # ================== 修复：转成 DataFrame 再 transform ==================
                if self.preprocess_pipe:
                    df = pd.DataFrame([raw_features])
                    transformed = self.preprocess_pipe.transform(df)
                    
                    # 每20条打印一次，避免刷屏
                    if self.print_count % 20 == 0:
                        print(f"\n🔄 Consumer #{self.consumer_id} - Event Transform:")
                        print(f"   Raw → category_id={raw_features['category_id']:.0f} | "
                              f"ts={raw_features['timestamp']:.0f} | "
                              f"behavior={raw_features['behavior_type']}")
                        print(f"   Transformed → {np.round(transformed[0], 3)}")
                    self.print_count += 1

                # 模拟处理
                time.sleep(self.processing_delay)
                self.bp_manager.metrics['consumed'] += 1
                self.bp_manager.buffer.task_done()

            except queue.Empty:
                continue

    def start(self):
        self.consumer_thread = threading.Thread(target=self.run)
        self.consumer_thread.daemon = True
        self.consumer_thread.start()

    def stop(self):
        self.running = False
        if self.consumer_thread:
            self.consumer_thread.join(timeout=2)


def build_preprocess_pipeline():
    numeric_features = ['category_id', 'timestamp']
    categorical_features = ['behavior_type']
    
    preprocessor = ColumnTransformer(
        transformers=[
            ('num', StandardScaler(), numeric_features),
            ('cat', OneHotEncoder(handle_unknown='ignore', sparse_output=False), categorical_features)
        ])
    
    pipeline = Pipeline(steps=[('preprocessor', preprocessor)])
    print("✅ Preprocessing Pipeline built (StandardScaler + OneHotEncoder)")
    return pipeline


def fit_pipeline_offline(pipeline, csv_path=r"D:\VScode python\bigdata\week_2\UserBehavior.csv", n_fit_rows=5000):
    print(f"🔧 Offline Fit started — using first {n_fit_rows} rows...")
    X_train = []
    count = 0
    
    with open(csv_path, 'r', encoding='utf-8') as f:
        reader = csv.DictReader(f)
        for row in reader:
            try:
                feat = [
                    float(row.get('category_id', 0)),
                    float(row.get('timestamp', time.time())),
                    row.get('behavior_type', 'view')
                ]
                X_train.append(feat)
                count += 1
                if count >= n_fit_rows:
                    break
            except:
                continue
    
    df_train = pd.DataFrame(X_train, columns=['category_id', 'timestamp', 'behavior_type'])
    pipeline.fit(df_train)
    print(f"✅ Pipeline fitted successfully with {len(X_train)} samples")
    return pipeline


def signal_handler(sig, frame, producer, consumers):
    print("\n🛑 Stopping Pipeline Preview System...")
    producer.stop()
    for c in consumers:
        c.stop()
    
    m = producer.bp_manager.metrics
    print(f"\n📊 Final Summary")
    print(f"   Produced : {m['produced']}")
    print(f"   Consumed : {m['consumed']}")
    print(f"   Dropped  : {m['dropped']}")
    print(f"   Backpressure activations: {m['backpressure_activations']}")
    print(f"   Final queue depth: {producer.bp_manager.buffer.qsize()}")
    sys.exit(0)


def run_task4_pipeline_preview(duration=20):
    print("🎓 Experiment 6 - Task 4: Pipeline Preview (CSV Stream + sklearn Pipeline)")
    print("=" * 80)
    
    bp_manager = BackpressureManager(max_buffer_size=200)
    
    # 1. 构建并离线Fit Pipeline
    pipeline = build_preprocess_pipeline()
    pipeline = fit_pipeline_offline(pipeline, n_fit_rows=5000)
    
    # 2. 启动Producer
    producer = StreamProducer(bp_manager, events_per_second=80)
    
    # 3. 启动Consumer
    consumer_count = 2
    consumers = [StreamConsumer(bp_manager, 0.005, i+1, pipeline) for i in range(consumer_count)]
    
    producer.start()
    for c in consumers:
        c.start()
    
    print(f"🚀 System running for {duration} seconds...")
    signal.signal(signal.SIGINT, lambda s, f: signal_handler(s, f, producer, consumers))
    
    try:
        time.sleep(duration)
        signal_handler(None, None, producer, consumers)
    except KeyboardInterrupt:
        signal_handler(None, None, producer, consumers)


if __name__ == "__main__":
    run_task4_pipeline_preview(duration=20)