"""
任务一：从"散装脚手架"到"工业级Pipeline"的整合重构

====================================================================
代码功能概述：
--------------------------------------------------------------------
本模块实现了从散乱脚本到工业级流处理管道的整合重构，构建了一套"事件生成 ->
队列缓冲 -> 背压调控 -> 异常容错"的完整实时数据流处理系统。通过CLI命令行
参数驱动，支持可配置的QPS速率、队列容量、消费者数量等关键参数。系统引入
背压机制防止过载，并在Consumer处理块中嵌入强健的try-except隔离，当遇到
残缺记录或格式异常的脏数据时，自动将其转存至dead_letter.log死信日志，
确保流处理进程永不因单条异常数据而崩溃退出。

====================================================================
核心架构模块：
--------------------------------------------------------------------
1. BackpressureManager（背压管理器）：
   - 维护带容量限制的Queue缓冲区，当队列负载超过80%阈值时激活背压
   - 背压激活时动态提升丢弃率（最高50%），缓解消费者压力
   - 负载低于阈值时逐步回调丢弃率，实现自愈恢复

2. StreamProducer（流数据生产者）：
   - 基于用户池/商品池模拟生成用户行为事件（pv/fav/cart/buy/comment）
   - 支持通过参数配置QPS（每秒事件数），内置生产速率控制
   - 生产时检查背压状态，根据drop_rate决定是否主动丢弃事件

3. StreamConsumer（流数据消费者）：
   - 从队列缓冲区持续获取事件并处理，模拟实际业务逻辑处理延迟
   - 核心容错机制：while True循环内嵌入try-except保护
   - 捕获异常后自动将脏数据追加写入dead_letter.log，然后继续处理下一条
   - 永不崩溃退出，保证流处理的持续性与稳定性

4. signal_handler（优雅停止处理器）：
   - 捕获SIGINT信号，实现优雅退出
   - 停止前输出完整统计：生产/消费/丢弃数量、背压激活次数、死信日志路径

====================================================================
执行流程说明：
--------------------------------------------------------------------
1. 参数解析阶段：
   - 通过argparse解析CLI参数（--qps, --queue_limit, --consumer_count等）
   - 将参数传递至run_pipeline()构建完整处理管道

2. 初始化阶段：
   - 创建BackpressureManager，设置队列容量与背压阈值
   - 创建指定数量的StreamConsumer实例
   - 创建StreamProducer并关联背压管理器
   - 初始化dead_letter.log日志文件

3. 启动运行阶段：
   - 启动生产者线程，开始按QPS生成事件
   - 启动所有消费者线程，并发处理事件
   - 注册信号处理器，监听Ctrl+C中断

4. 背压调控阶段：
   - 当队列负载 >= 80%，激活背压，打印"Backpressure Activated"
   - 逐步提升丢弃率，生产者主动丢弃部分事件
   - 当负载 < 80%，释放背压，打印"Backpressure Released"，逐步回调丢弃率

5. 容错处理阶段：
   - 消费者处理每条事件时，异常被try-except捕获
   - 异常事件连同错误信息追加写入dead_letter.log
   - 打印"[Consumer#N] 捕获异常，已写入死信队列"提示
   - 继续处理下一条事件，绝不退出循环

6. 优雅停止阶段：
   - 运行时长到达或收到SIGINT，触发signal_handler
   - 依次停止生产者、所有消费者
   - 打印最终统计信息与死信日志路径

====================================================================
使用示例：
--------------------------------------------------------------------
# 基础启动（默认参数）
python r1.py

# 自定义QPS和队列容量
python r1.py --qps 100 --queue_limit 500

# 高并发压测
python r1.py --qps 200 --queue_limit 1000 --consumer_count 4

# 长时间稳定性测试
python r1.py --qps 50 --queue_limit 200 --duration 60
"""

import argparse
import time
import threading
import queue
import signal
import sys
import csv
from datetime import datetime
from collections import defaultdict
import random
import os

# ============ 路径配置 ============
MODEL_PATH = r'D:\VScode python\bigdata\week_7\model.pkl'
DATA_PATH = r'D:\VScode python\bigdata\week_2\UserBehavior.csv'
DEAD_LETTER_LOG = r'D:\VScode python\bigdata\week_8\dead_letter.log'

# ============ 全局变量 ============
event_queue = None
is_running = True
model = None

# ============ 背压管理器 ============
class BackpressureManager:
    """背压管理器，当消费者处理能力跟不上生产者速度时缓解系统压力"""

    def __init__(self, max_buffer_size=1000, threshold=0.8):
        self.max_buffer_size = max_buffer_size
        self.threshold = threshold
        self.buffer = queue.Queue(maxsize=int(max_buffer_size) if max_buffer_size != float('inf') else 0)
        self.backpressure_active = False
        self.drop_rate = 0.0

        self.metrics = {
            'produced': 0,
            'consumed': 0,
            'dropped': 0,
            'backpressure_activations': 0
        }

    def should_apply_backpressure(self):
        if self.max_buffer_size == float('inf'):
            return False
        current_fill_ratio = self.buffer.qsize() / self.max_buffer_size
        return current_fill_ratio >= self.threshold

    def apply_backpressure(self):
        if self.should_apply_backpressure():
            if not self.backpressure_active:
                print(f"[Backpressure] Activated: buffer load {(self.buffer.qsize() / self.max_buffer_size)*100:.2f}%")
                self.backpressure_active = True
                self.metrics['backpressure_activations'] += 1
                self.drop_rate = min(0.5, self.drop_rate + 0.1)
            return True
        else:
            if self.backpressure_active:
                print(f"[Backpressure] Released: buffer load {(self.buffer.qsize() / self.max_buffer_size)*100:.2f}%")
                self.backpressure_active = False
                self.drop_rate = max(0.0, self.drop_rate - 0.05)
            return False


# ============ 生产者 ============
class StreamProducer:
    """数据流生产者"""

    def __init__(self, backpressure_manager, qps=100):
        self.bp_manager = backpressure_manager
        self.qps = qps
        self.delay_between_events = 1.0 / qps if qps > 0 else 0.01
        self.running = False
        self.producer_thread = None

        self.user_pool = [f"user_{i}" for i in range(1, 1001)]
        self.item_pool = [f"item_{i}" for i in range(1, 501)]
        self.event_types = ['pv', 'fav', 'cart', 'buy', 'comment']

    def generate_event(self):
        """生成单个事件"""
        event = {
            'timestamp': int(time.time()),
            'user_id': random.choice(self.user_pool),
            'item_id': random.choice(self.item_pool),
            'category_id': random.randint(1000, 5000),
            'behavior_type': random.choice(self.event_types)
        }
        return event

    def run(self):
        print(f"[Producer] 启动生产者 (QPS: {self.qps})")
        if self.bp_manager.max_buffer_size == float('inf'):
            print(f"[Producer] 队列大小: infinite")
        else:
            print(f"[Producer] 队列大小: {self.bp_manager.max_buffer_size}, 背压阈值: {self.bp_manager.threshold*100}%")

        self.running = True

        while self.running:
            self.bp_manager.apply_backpressure()

            should_drop = (
                self.bp_manager.backpressure_active and
                random.random() < self.bp_manager.drop_rate
            )

            if not should_drop:
                event = self.generate_event()
                try:
                    self.bp_manager.buffer.put(event, timeout=0.1)
                    self.bp_manager.metrics['produced'] += 1

                    if self.bp_manager.metrics['produced'] % 1000 == 0:
                        print(f"[Producer] 已生产 {self.bp_manager.metrics['produced']} 条记录")

                except queue.Full:
                    self.bp_manager.metrics['dropped'] += 1
            else:
                self.bp_manager.metrics['dropped'] += 1

            time.sleep(self.delay_between_events)

    def start(self):
        self.producer_thread = threading.Thread(target=self.run)
        self.producer_thread.daemon = True
        self.producer_thread.start()

    def stop(self):
        self.running = False
        if self.producer_thread:
            self.producer_thread.join(timeout=2)


# ============ 消费者 ============
class StreamConsumer:
    """数据流消费者，包含容错机制与死信降级处理"""

    def __init__(self, backpressure_manager, consumer_id=0, processing_delay=0.01):
        self.bp_manager = backpressure_manager
        self.consumer_id = consumer_id
        self.processing_delay = processing_delay
        self.running = False
        self.consumer_thread = None
        self.event_stats = defaultdict(int)
        self.start_time = time.time()

    def process_event(self, event):
        """处理单个事件，模拟实际业务逻辑"""
        time.sleep(self.processing_delay)
        event_type = event.get('behavior_type', 'unknown')
        self.event_stats[event_type] += 1

    def write_dead_letter(self, event, error_msg):
        """将异常记录写入死信日志文件"""
        timestamp = datetime.now().isoformat()
        with open(DEAD_LETTER_LOG, 'a', encoding='utf-8') as f:
            f.write(f"{timestamp} | Consumer#{self.consumer_id} | Error: {error_msg} | Event: {event}\n")

    def run(self):
        print(f"[Consumer#{self.consumer_id}] 启动消费者")
        print(f"[Consumer#{self.consumer_id}] 处理延迟: {self.processing_delay}s")

        self.running = True

        while self.running:
            try:
                # 从缓冲区获取事件
                event = self.bp_manager.buffer.get(timeout=0.5)

                # ========== 容错机制：保护处理逻辑 ==========
                try:
                    self.process_event(event)
                    self.bp_manager.metrics['consumed'] += 1

                    if self.bp_manager.metrics['consumed'] % 500 == 0:
                        elapsed_time = time.time() - self.start_time
                        rate = self.bp_manager.metrics['consumed'] / elapsed_time if elapsed_time > 0 else 0
                        print(f"[Consumer#{self.consumer_id}] 已消费 {self.bp_manager.metrics['consumed']} 条, "
                              f"速率: {rate:.2f} 条/秒")

                    self.bp_manager.buffer.task_done()

                except Exception as e:
                    # 捕获处理异常，将异常数据写入死信日志
                    error_msg = str(e)
                    self.write_dead_letter(event, error_msg)
                    print(f"[Consumer#{self.consumer_id}] 捕获异常，已写入死信队列: {error_msg}")
                    # 必须继续处理下一条数据，不能崩溃退出
                    self.bp_manager.buffer.task_done()
                    continue

            except queue.Empty:
                continue
            except Exception as e:
                # 捕获队列操作异常，写入死信日志后继续
                print(f"[Consumer#{self.consumer_id}] 队列操作异常: {e}")
                continue

    def start(self):
        self.consumer_thread = threading.Thread(target=self.run)
        self.consumer_thread.daemon = True
        self.consumer_thread.start()

    def stop(self):
        self.running = False
        if self.consumer_thread:
            self.consumer_thread.join(timeout=2)


# ============ 信号处理器 ============
def signal_handler(sig, frame, producer, consumers):
    """优雅停止程序"""
    print('\n\n[System] 正在停止流处理系统...')
    producer.stop()
    for consumer in consumers:
        consumer.stop()
    print('[System] 系统已停止')

    bp_manager = producer.bp_manager
    print("\n最终统计:")
    print(f"  总生产: {bp_manager.metrics['produced']}")
    print(f"  总消费: {bp_manager.metrics['consumed']}")
    print(f"  总丢弃: {bp_manager.metrics['dropped']}")
    print(f"  背压激活次数: {bp_manager.metrics['backpressure_activations']}")
    print(f"  队列剩余: {bp_manager.buffer.qsize()}")
    print(f"  死信日志: {DEAD_LETTER_LOG}")

    sys.exit(0)


# ============ 主函数 ============
def run_pipeline(qps, queue_limit, consumer_count, processing_delay, duration):
    """
    运行流处理管道

    Args:
        qps: 每秒生产事件数
        queue_limit: 队列最大容量
        consumer_count: 消费者数量
        processing_delay: 每个事件处理延迟（秒）
        duration: 运行时间（秒）
    """
    global is_running

    print("=" * 60)
    print("工业级流处理 Pipeline")
    print("=" * 60)
    print(f"QPS: {qps}")
    print(f"队列容量: {queue_limit}")
    print(f"消费者数量: {consumer_count}")
    print(f"处理延迟: {processing_delay}s")
    print(f"运行时长: {duration}s")
    print("=" * 60)

    # 初始化死信日志文件
    with open(DEAD_LETTER_LOG, 'w', encoding='utf-8') as f:
        f.write(f"# 死信日志初始化时间: {datetime.now().isoformat()}\n")

    # 创建背压管理器
    bp_manager = BackpressureManager(
        max_buffer_size=queue_limit,
        threshold=0.8
    )

    # 创建生产者
    producer = StreamProducer(bp_manager, qps=qps)

    # 创建多个消费者
    consumers = []
    for i in range(consumer_count):
        consumer = StreamConsumer(bp_manager, consumer_id=i+1, processing_delay=processing_delay)
        consumers.append(consumer)

    # 注册信号处理器
    signal.signal(signal.SIGINT,
                  lambda sig, frame: signal_handler(sig, frame, producer, consumers))

    # 启动所有组件
    producer.start()
    for consumer in consumers:
        consumer.start()

    print("\n[System] 系统运行中，按 Ctrl+C 优雅停止...")

    try:
        time.sleep(duration)
        print(f"\n[System] 运行时间已到 ({duration}s)，准备停止...")
        signal_handler(None, None, producer, consumers)
    except KeyboardInterrupt:
        signal_handler(None, None, producer, consumers)


def main():
    """CLI入口点"""
    parser = argparse.ArgumentParser(
        description='工业级流处理 Pipeline',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
示例:
  python r1.py --qps 100 --queue_limit 500
  python r1.py --qps 200 --queue_limit 1000 --consumer_count 4
  python r1.py --qps 50 --queue_limit 200 --duration 60
        """
    )

    parser.add_argument('--qps', type=int, default=100,
                        help='每秒生产事件数 (默认: 100)')
    parser.add_argument('--queue_limit', type=int, default=500,
                        help='队列最大容量 (默认: 500)')
    parser.add_argument('--consumer_count', type=int, default=2,
                        help='消费者数量 (默认: 2)')
    parser.add_argument('--processing_delay', type=float, default=0.01,
                        help='每个事件处理延迟秒数 (默认: 0.01)')
    parser.add_argument('--duration', type=int, default=30,
                        help='运行时间秒数 (默认: 30)')

    args = parser.parse_args()

    run_pipeline(
        qps=args.qps,
        queue_limit=args.queue_limit,
        consumer_count=args.consumer_count,
        processing_delay=args.processing_delay,
        duration=args.duration
    )


if __name__ == '__main__':
    main()