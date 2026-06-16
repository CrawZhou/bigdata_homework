import time
import threading
import queue
import signal
import sys
from datetime import datetime
from collections import defaultdict
import random
import csv
import os


class MetricsCollector:
    """指标采集器：每0.5秒采样，写入experiment_metrics.csv"""
    
    def __init__(self, buffer_queue, bp_manager, experiment_params, output_file="experiment_metrics.csv"):
        self.buffer_queue = buffer_queue
        self.bp_manager = bp_manager
        self.experiment_params = experiment_params
        self.output_file = output_file
        self.running = False
        self.collector_thread = None
        self.start_time = time.time()
        
        if os.path.exists(self.output_file):
            os.remove(self.output_file)
        
        with open(self.output_file, 'w', newline='', encoding='utf-8') as csvfile:
            fieldnames = [
                'timestamp', 'elapsed_sec', 'queue_depth', 'max_capacity', 
                'load_pct', 'producer_rate', 'consumer_time', 'n_consumers', 
                'backpressure_on'
            ]
            csv.DictWriter(csvfile, fieldnames=fieldnames).writeheader()
    
    def collect_and_write(self):
        timestamp = time.time()
        elapsed_sec = timestamp - self.start_time
        queue_depth = self.buffer_queue.qsize()
        max_capacity = self.bp_manager.max_buffer_size
        load_pct = queue_depth / max_capacity if max_capacity > 0 else 0
        producer_rate = self.experiment_params['production_rate']
        consumer_time = self.experiment_params['processing_delay']
        n_consumers = self.experiment_params['consumer_count']
        backpressure_on = self.bp_manager.backpressure_active

        if max_capacity == float('inf'):
            max_capacity = -1
            load_pct = 0

        data = {
            'timestamp': timestamp,
            'elapsed_sec': round(elapsed_sec, 3),
            'queue_depth': queue_depth,
            'max_capacity': int(max_capacity) if max_capacity != -1 else -1,
            'load_pct': round(load_pct, 4),
            'producer_rate': producer_rate,
            'consumer_time': consumer_time,
            'n_consumers': n_consumers,
            'backpressure_on': backpressure_on
        }

        with open(self.output_file, 'a', newline='', encoding='utf-8') as csvfile:
            fieldnames = [
                'timestamp', 'elapsed_sec', 'queue_depth', 'max_capacity', 
                'load_pct', 'producer_rate', 'consumer_time', 'n_consumers', 
                'backpressure_on'
            ]
            csv.DictWriter(csvfile, fieldnames=fieldnames).writerow(data)
    
    def run(self):
        print("Starting metrics collector (0.5s sampling)")
        self.running = True
        while self.running:
            self.collect_and_write()
            time.sleep(0.5)
    
    def start(self):
        self.collector_thread = threading.Thread(target=self.run)
        self.collector_thread.daemon = True
        self.collector_thread.start()
    
    def stop(self):
        self.running = False
        if self.collector_thread:
            self.collector_thread.join(timeout=1)


class BackpressureManager:
    """
    任务2标准背压管理器
    - 有界队列 queue.Queue(maxsize=N)
    - 水位线：HIGH=0.85，LOW=0.30
    - 支持无限队列（完全不触发背压）
    """
    
    def __init__(self, max_buffer_size=100):
        self.max_buffer_size = max_buffer_size
        self.HIGH_THRESHOLD = 0.85
        self.LOW_THRESHOLD = 0.30
        self.backpressure_active = False

        if max_buffer_size == float('inf'):
            self.buffer = queue.Queue()
        else:
            self.buffer = queue.Queue(maxsize=int(max_buffer_size))

        self.metrics = {
            'produced': 0,
            'consumed': 0,
            'dropped': 0,
            'backpressure_activations': 0
        }

    def check_water_level(self):
        if self.max_buffer_size == float('inf'):
            return False
        
        current_size = self.buffer.qsize()
        load_pct = current_size / self.max_buffer_size

        if load_pct >= self.HIGH_THRESHOLD:
            if not self.backpressure_active:
                print(f"⚠️ 触发背压：缓冲区过载 {load_pct:.1%}")
                self.backpressure_active = True
                self.metrics['backpressure_activations'] += 1
            return True
        elif load_pct <= self.LOW_THRESHOLD and self.backpressure_active:
            print(f"✅ 背压解除：压力恢复 {load_pct:.1%}")
            self.backpressure_active = False
            return False
        return self.backpressure_active


class StreamProducer:
    """任务2标准生产者：支持指数退避 Exponential Backoff"""
    
    def __init__(self, backpressure_manager, events_per_second=100):
        self.bp_manager = backpressure_manager
        self.base_rate = events_per_second
        self.base_delay = 1.0 / self.base_rate if self.base_rate > 0 else 0.01
        self.current_delay = self.base_delay
        self.max_delay = self.base_delay * 16
        self.running = False
        self.producer_thread = None

        self.user_pool = [f"user_{i}" for i in range(1, 1001)]
        self.item_pool = [f"item_{i}" for i in range(1, 501)]
        self.event_types = ['view', 'click', 'purchase', 'add_to_cart']
        
    def generate_event(self):
        return {
            'timestamp': time.time(),
            'datetime': datetime.now().isoformat(),
            'user_id': random.choice(self.user_pool),
            'item_id': random.choice(self.item_pool),
            'event_type': random.choice(self.event_types),
            'session_id': f"sess_{int(time.time())}_{random.randint(1000, 9999)}"
        }
    
    def run(self):
        print("🚀 启动生产者")
        self.running = True
        while self.running:
            # 水位检测
            self.bp_manager.check_water_level()
            bp_active = self.bp_manager.backpressure_active

            # 指数退避（任务书核心要求）
            if bp_active:
                self.current_delay = min(self.current_delay * 2, self.max_delay)
            else:
                self.current_delay = max(self.current_delay / 2, self.base_delay)

            try:
                event = self.generate_event()
                self.bp_manager.buffer.put(event, timeout=0.1)
                self.bp_manager.metrics['produced'] += 1
            except queue.Full:
                self.bp_manager.metrics['dropped'] += 1

            time.sleep(self.current_delay)
    
    def start(self):
        self.producer_thread = threading.Thread(target=self.run)
        self.producer_thread.daemon = True
        self.producer_thread.start()
    
    def stop(self):
        self.running = False
        if self.producer_thread:
            self.producer_thread.join(timeout=2)


class StreamConsumer:
    """任务2标准消费者"""
    
    def __init__(self, backpressure_manager, processing_delay=0.01, consumer_id=0):
        self.bp_manager = backpressure_manager
        self.processing_delay = processing_delay
        self.consumer_id = consumer_id
        self.running = False
        self.consumer_thread = None
        self.start_time = time.time()
    
    def process_event(self, event):
        time.sleep(self.processing_delay)
    
    def run(self):
        print(f"⚡ 消费者 {self.consumer_id} 启动")
        self.running = True
        while self.running:
            try:
                event = self.bp_manager.buffer.get(timeout=0.5)
                self.process_event(event)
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


def signal_handler(sig, frame, producer, consumers, metrics_collector):
    print('\n🛑 正在停止系统')
    producer.stop()
    for c in consumers:
        c.stop()
    metrics_collector.stop()

    m = producer.bp_manager.metrics
    print(f"\n📊 实验摘要")
    print(f"总生产：{m['produced']}")
    print(f"总消费：{m['consumed']}")
    print(f"总丢弃：{m['dropped']}")
    print(f"背压次数：{m['backpressure_activations']}")
    print(f"最终队列深度：{producer.bp_manager.buffer.qsize()}")
    sys.exit(0)


def run_experiment(
    buffer_size=float('inf'),
    production_rate=10,
    consumer_count=1,
    processing_delay=0.2,
    experiment_duration=15,
    enable_backpressure=True  # 添加这个参数，但在此版本中始终启用背压
):
    print("🎓 实验2：数据流监听消费与背压机制")
    print("=" * 50)

    bp_manager = BackpressureManager(max_buffer_size=buffer_size)
    
    experiment_params = {
        'production_rate': production_rate,
        'processing_delay': processing_delay,
        'consumer_count': consumer_count
    }

    producer = StreamProducer(bp_manager, events_per_second=production_rate)
    consumers = [StreamConsumer(bp_manager, processing_delay, i+1) for i in range(consumer_count)]
    metrics_collector = MetricsCollector(bp_manager.buffer, bp_manager, experiment_params)

    signal.signal(signal.SIGINT, lambda sig, frame: signal_handler(sig, frame, producer, consumers, metrics_collector))

    producer.start()
    for c in consumers:
        c.start()
    metrics_collector.start()

    print(f"配置：生产速率={production_rate}/s，消费者={consumer_count}，处理延时={processing_delay}s")
    print(f"队列容量={'无限' if buffer_size==float('inf') else buffer_size}")
    print(f"实验时长：{experiment_duration}秒")
    print("-" * 50)

    try:
        time.sleep(experiment_duration)
        signal_handler(None, None, producer, consumers, metrics_collector)
    except KeyboardInterrupt:
        signal_handler(None, None, producer, consumers, metrics_collector)


def main():
    run_experiment(
        buffer_size=float('inf'),
        production_rate=10,
        consumer_count=2,
        processing_delay=0.2,
        experiment_duration=15
    )

if __name__ == "__main__":
    main()