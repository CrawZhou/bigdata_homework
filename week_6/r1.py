import json
import time
import threading
import queue
import signal
import sys
from datetime import datetime
from collections import deque, defaultdict
import random
import csv


class MetricsCollector:
    """
    指标采集器
    
    每0.5秒采样一次系统指标，并写入experiment_metrics.csv文件
    """
    
    def __init__(self, buffer_queue, bp_manager, experiment_params, output_file="experiment_metrics.csv"):
        """
        初始化指标采集器
        
        Args:
            buffer_queue: 共享队列引用
            bp_manager: 背压管理器
            experiment_params: 实验参数字典
            output_file: 输出文件路径
        """
        self.buffer_queue = buffer_queue
        self.bp_manager = bp_manager
        self.experiment_params = experiment_params
        self.output_file = output_file
        self.running = False
        self.collector_thread = None
        self.start_time = time.time()
        
        # 确保CSV文件有正确的头部
        with open(self.output_file, 'w', newline='', encoding='utf-8') as csvfile:
            fieldnames = [
                'timestamp', 'elapsed_sec', 'queue_depth', 'max_capacity', 
                'load_pct', 'producer_rate', 'consumer_time', 'n_consumers', 
                'backpressure_on'
            ]
            writer = csv.DictWriter(csvfile, fieldnames=fieldnames)
            writer.writeheader()
    
    def collect_and_write(self):
        """收集当前指标并写入CSV文件"""
        timestamp = time.time()
        elapsed_sec = timestamp - self.start_time
        queue_depth = self.buffer_queue.qsize()
        max_capacity = self.bp_manager.max_buffer_size
        load_pct = queue_depth / max_capacity if max_capacity > 0 else 0
        producer_rate = self.experiment_params['production_rate']
        consumer_time = self.experiment_params['processing_delay']
        n_consumers = self.experiment_params['consumer_count']
        backpressure_on = self.bp_manager.backpressure_active
        
        # 特殊处理无限队列的情况
        if max_capacity == float('inf'):
            max_capacity = -1
            load_pct = 0  # 对于无限队列，载荷率没有意义
        
        # 准备要写入的数据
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
        
        # 写入CSV文件
        with open(self.output_file, 'a', newline='', encoding='utf-8') as csvfile:
            fieldnames = [
                'timestamp', 'elapsed_sec', 'queue_depth', 'max_capacity', 
                'load_pct', 'producer_rate', 'consumer_time', 'n_consumers', 
                'backpressure_on'
            ]
            writer = csv.DictWriter(csvfile, fieldnames=fieldnames)
            writer.writerow(data)
    
    def run(self):
        """运行指标采集器"""
        print("Starting metrics collector...")
        self.running = True
        
        while self.running:
            self.collect_and_write()
            time.sleep(0.5)  # 每0.5秒采样一次
    
    def start(self):
        """启动指标采集线程"""
        self.collector_thread = threading.Thread(target=self.run)
        self.collector_thread.daemon = True
        self.collector_thread.start()
    
    def stop(self):
        """停止指标采集器"""
        self.running = False
        if self.collector_thread:
            self.collector_thread.join(timeout=1)


class BackpressureManager:
    """
    背压管理器
    
    当消费者处理能力跟不上生产者速度时，通过控制机制缓解系统压力
    """
    
    def __init__(self, max_buffer_size=1000, threshold=0.8):
        """
        初始化背压管理器
        
        Args:
            max_buffer_size: 缓冲区最大大小
            threshold: 触发背压的阈值（百分比）
        """
        self.max_buffer_size = max_buffer_size
        self.threshold = threshold
        self.buffer = queue.Queue(maxsize=int(max_buffer_size) if max_buffer_size != float('inf') else 0)
        self.backpressure_active = False
        self.drop_rate = 0.0  # 丢弃率，当背压激活时启用
        
        # 监控指标
        self.metrics = {
            'produced': 0,
            'consumed': 0,
            'dropped': 0,
            'backpressure_activations': 0
        }
    
    def should_apply_backpressure(self):
        """判断是否需要应用背压"""
        if self.max_buffer_size == float('inf'):
            return False  # 如果是无限队列，则不应用背压
        current_fill_ratio = self.buffer.qsize() / self.max_buffer_size
        return current_fill_ratio >= self.threshold
    
    def apply_backpressure(self):
        """应用背压策略"""
        if self.should_apply_backpressure():
            if not self.backpressure_active:
                print(f"Backpressure activated: buffer load {(self.buffer.qsize() / self.max_buffer_size)*100:.2f}%")
                self.backpressure_active = True
                self.metrics['backpressure_activations'] += 1
                # 提高丢弃率
                self.drop_rate = min(0.5, self.drop_rate + 0.1)
            return True
        else:
            if self.backpressure_active:
                print(f"Backpressure released: buffer load {(self.buffer.qsize() / self.max_buffer_size)*100:.2f}%")
                self.backpressure_active = False
                # 逐渐降低丢弃率
                self.drop_rate = max(0.0, self.drop_rate - 0.05)
            return False


class StreamProducer:
    """
    数据流生产者
    
    模拟真实场景中的数据产生，比如用户行为日志
    """
    
    def __init__(self, backpressure_manager, events_per_second=200):
        """
        初始化生产者
        
        Args:
            backpressure_manager: 背压管理器
            events_per_second: 每秒生成事件的数量
        """
        self.bp_manager = backpressure_manager
        self.events_per_second = events_per_second
        self.delay_between_events = 1.0 / events_per_second if events_per_second > 0 else 0.01
        self.running = False
        self.producer_thread = None
        
        # 用户和商品池
        self.user_pool = [f"user_{i}" for i in range(1, 1001)]
        self.item_pool = [f"item_{i}" for i in range(1, 501)]
        self.event_types = ['view', 'click', 'purchase', 'add_to_cart']
        
    def generate_event(self):
        """生成单个事件"""
        event = {
            'timestamp': time.time(),
            'datetime': datetime.now().isoformat(),
            'user_id': random.choice(self.user_pool),
            'item_id': random.choice(self.item_pool),
            'event_type': random.choice(self.event_types),
            'session_id': f"sess_{int(time.time())}_{random.randint(1000, 9999)}"
        }
        return event
    
    def run(self):
        """运行生产者"""
        print("Starting stream producer...")
        print(f"Events per second: {self.events_per_second}")
        if self.bp_manager.max_buffer_size == float('inf'):
            print("Queue size: infinite")
        else:
            print(f"Queue size: {self.bp_manager.max_buffer_size}, threshold: {self.bp_manager.threshold*100}%")
        print("Press Ctrl+C to gracefully stop the program")
        print("-" * 50)
        
        self.running = True
        
        while self.running:
            # 应用背压
            self.bp_manager.apply_backpressure()
            
            # 根据背压状态决定是否生成数据
            should_drop = (
                self.bp_manager.backpressure_active and 
                random.random() < self.bp_manager.drop_rate
            )
            
            if not should_drop:
                event = self.generate_event()
                
                try:
                    # 尝试放入缓冲区，如果满了则等待
                    self.bp_manager.buffer.put(event, timeout=0.1)
                    self.bp_manager.metrics['produced'] += 1
                    
                    # 打印生产速率信息
                    if self.bp_manager.metrics['produced'] % 1000 == 0:
                        print(f"Produced {self.bp_manager.metrics['produced']} records")
                        
                except queue.Full:
                    # 如果缓冲区满且无法放入，则丢弃
                    self.bp_manager.metrics['dropped'] += 1
                    print(f"Buffer full, dropping data, dropped {self.bp_manager.metrics['dropped']} records")
            else:
                # 主动丢弃数据以减轻压力
                self.bp_manager.metrics['dropped'] += 1
            
            # 控制生产速度
            time.sleep(self.delay_between_events)
    
    def start(self):
        """启动生产者线程"""
        self.producer_thread = threading.Thread(target=self.run)
        self.producer_thread.daemon = True
        self.producer_thread.start()
    
    def stop(self):
        """停止生产者"""
        self.running = False
        if self.producer_thread:
            self.producer_thread.join(timeout=2)


class StreamConsumer:
    """
    数据流消费者
    
    处理从缓冲区来的数据，模拟实际业务处理
    """
    
    def __init__(self, backpressure_manager, processing_delay=0.01, consumer_id=0):
        """
        初始化消费者
        
        Args:
            backpressure_manager: 背压管理器
            processing_delay: 单个事件处理延时
            consumer_id: 消费者ID，用于标识不同的消费者
        """
        self.bp_manager = backpressure_manager
        self.processing_delay = processing_delay
        self.consumer_id = consumer_id
        self.running = False
        self.consumer_thread = None
        
        # 统计信息
        self.event_stats = defaultdict(int)
        self.start_time = time.time()
    
    def process_event(self, event):
        """处理单个事件，模拟实际业务逻辑"""
        # 模拟处理时间
        time.sleep(self.processing_delay)
        
        # 更新统计信息
        event_type = event.get('event_type', 'unknown')
        self.event_stats[event_type] += 1
    
    def run(self):
        """运行消费者"""
        print(f"Starting stream consumer #{self.consumer_id}...")
        print(f"Processing delay: {self.processing_delay}s")
        print("-" * 50)
        
        self.running = True
        
        while self.running:
            try:
                # 从缓冲区获取事件
                event = self.bp_manager.buffer.get(timeout=0.5)
                
                # 处理事件
                self.process_event(event)
                
                # 更新消费计数
                self.bp_manager.metrics['consumed'] += 1
                
                # 打印消费速率信息
                if self.bp_manager.metrics['consumed'] % 500 == 0:
                    elapsed_time = time.time() - self.start_time
                    rate = self.bp_manager.metrics['consumed'] / elapsed_time if elapsed_time > 0 else 0
                    print(f"Consumer#{self.consumer_id} - Consumed {self.bp_manager.metrics['consumed']} records, "
                          f"average rate: {rate:.2f} records/s")
                
                # 标记任务完成
                self.bp_manager.buffer.task_done()
                
            except queue.Empty:
                # 缓冲区为空，继续等待
                continue
    
    def start(self):
        """启动消费者线程"""
        self.consumer_thread = threading.Thread(target=self.run)
        self.consumer_thread.daemon = True
        self.consumer_thread.start()
    
    def stop(self):
        """停止消费者"""
        self.running = False
        if self.consumer_thread:
            self.consumer_thread.join(timeout=2)


def signal_handler(sig, frame, producer, consumers, metrics_collector):
    """信号处理器，用于优雅地停止程序"""
    print('\n\nStopping stream processing system...')
    producer.stop()
    for consumer in consumers:
        consumer.stop()
    metrics_collector.stop()
    print('System stopped')
    
    # 打印最终统计
    print("\nFinal stats:")
    bp_manager = producer.bp_manager  # 获取共享的背压管理器
    print(f"  Total produced: {bp_manager.metrics['produced']}")
    print(f"  Total consumed: {bp_manager.metrics['consumed']}")
    print(f"  Total dropped: {bp_manager.metrics['dropped']}")
    print(f"  Backpressure activations: {bp_manager.metrics['backpressure_activations']}")
    print(f"  Final queue depth: {bp_manager.buffer.qsize()}")
    
    sys.exit(0)


def run_experiment(
    buffer_size=500,
    production_rate=100,
    consumer_count=2,
    processing_delay=0.02,
    experiment_duration=15,
    enable_backpressure=True
):
    """
    运行实验的主函数
    
    Args:
        buffer_size: 队列大小，float('inf')表示无限队列
        production_rate: 每秒生产事件数
        consumer_count: 消费者数量
        processing_delay: 每个事件处理的延迟（秒）
        experiment_duration: 实验运行时间（秒）
        enable_backpressure: 是否启用背压机制
    """

    
    # 创建背压管理器
    bp_manager = BackpressureManager(
        max_buffer_size=buffer_size,
        threshold=0.7 if buffer_size != float('inf') else 0.9  # 无限队列使用较高阈值
    )
    
    # 创建实验参数字典
    experiment_params = {
        'production_rate': production_rate,
        'processing_delay': processing_delay,
        'consumer_count': consumer_count,
        'enable_backpressure': enable_backpressure
    }
    
    # 创建生产者
    producer = StreamProducer(bp_manager, events_per_second=production_rate)
    
    # 创建多个消费者
    consumers = []
    for i in range(consumer_count):
        consumer = StreamConsumer(bp_manager, processing_delay=processing_delay, consumer_id=i+1)
        consumers.append(consumer)
    
    # 创建指标采集器
    metrics_collector = MetricsCollector(
        bp_manager.buffer, 
        bp_manager, 
        experiment_params
    )
    
    # 注册信号处理器
    signal.signal(signal.SIGINT, 
                  lambda sig, frame: signal_handler(sig, frame, producer, consumers, metrics_collector))
    
    # 启动生产者、消费者和指标采集器
    producer.start()
    for consumer in consumers:
        consumer.start()
    metrics_collector.start()
    
    print(f"\nSystem running...")
    print(f"Config: Production rate {production_rate}/s, {consumer_count} consumers, processing delay {processing_delay}s")
    if enable_backpressure:
        print(f"Backpressure enabled")
    else:
        print(f"Backpressure disabled")
    print(f"Experiment will run for {experiment_duration} seconds")
    
    try:
        # 运行固定时长的实验
        time.sleep(experiment_duration)
        
        # 实验结束，打印统计摘要
        print(f"\nExperiment time is up ({experiment_duration}s), preparing to stop...")
        signal_handler(None, None, producer, consumers, metrics_collector)
        
    except KeyboardInterrupt:
        signal_handler(None, None, producer, consumers, metrics_collector)


def main():
    """主入口函数"""
    # 默认参数
    BUFFER_SIZE = 500  # 可设置为 float('inf') 表示无限队列
    PRODUCTION_RATE = 100  # 每秒生产事件数
    CONSUMER_COUNT = 2     # 消费者数量 - 现在是真正可配置的参数
    PROCESSING_DELAY = 0.02  # 每个事件处理的延迟（秒）
    EXPERIMENT_DURATION = 15  # 实验运行时间（秒）
    ENABLE_BACKPRESSURE = True  # 是否启用背压
    
    # 运行实验
    run_experiment(
        buffer_size=BUFFER_SIZE,
        production_rate=PRODUCTION_RATE,
        consumer_count=CONSUMER_COUNT,
        processing_delay=PROCESSING_DELAY,
        experiment_duration=EXPERIMENT_DURATION,
        enable_backpressure=ENABLE_BACKPRESSURE
    )


if __name__ == "__main__":
    main()