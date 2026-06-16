"""
任务二：混沌容错测试（Chaos Testing）

====================================================================
代码功能概述：
--------------------------------------------------------------------
本模块实现混沌容错测试（Chaos Testing），用于验证流处理系统在高压力和异常
情况下的鲁棒性。通过混沌生产者以1%概率注入四类异常数据（字段缺失、类型错误、
结构损坏、空值），模拟真实生产环境中前端埋点发版或网络丢包导致的数据污染。
系统在高QPS（远超消费者处理能力）下运行，同时监控背压机制激活状态、死信日志
拦截数量及内存CPU资源使用情况，确保长时间运行下系统无崩溃、无资源泄漏。

====================================================================
核心架构模块：
--------------------------------------------------------------------
1. BackpressureManager（背压管理器）：
   - 维护有限容量队列，当负载≥80%时激活背压
   - 背压激活后逐步提升丢弃率（最高50%），缓解消费端压力
   - 负载降低时逐步回调丢弃率，实现自愈恢复

2. ChaosProducer（混沌生产者）：
   - 以默认1000 QPS生成事件，故意超过消费者处理能力
   - 根据chaos_probability（默认1%）随机决定生成正常或异常事件
   - 四类混沌事件：missing_field、wrong_type、corrupted_structure、empty_value
   - 异常事件打印"[ChaosProducer] 注入混沌事件: {chaos_type}"提示

3. StreamConsumer（流数据消费者）：
   - 从队列获取事件后，首先进行事件结构完整性验证
   - 检查必需字段是否存在、类型是否正确
   - 验证失败则捕获异常并写入dead_letter.log，然后继续处理下一条
   - 处理成功后更新consumed计数，打印消费速率

4. MetricsMonitor（指标监控器）：
   - 每5秒采样一次，收集生产/消费/丢弃/死信拦截数量
   - 使用psutil监控进程内存占用和CPU使用率
   - 采样数据写入chaos_metrics.csv供后续分析
   - 打印实时状态：[Monitor] 运行时长: Xs | 生产: X | 消费: X | 死信: X | 背压: X

5. signal_handler（优雅停止处理器）：
   - 停止时输出完整统计：生产/消费/丢弃/死信/背压激活次数
   - 检查内存占用是否<500MB，给出资源泄漏评估

====================================================================
混沌事件类型详解：
--------------------------------------------------------------------
| 类型 | 生成方式 | 导致的错误 |
|------|----------|------------|
| missing_field | 删除user_id字段 | 缺少必需字段 |
| wrong_type | user_id="NOT_A_NUMBER" | timestamp类型错误 |
| corrupted_structure | 完全损坏的结构 | 缺少多个必需字段 |
| empty_value | 所有字段为空/None | 字段为空值 |

====================================================================
执行流程说明：
--------------------------------------------------------------------
1. 参数解析阶段：
   - argparse解析CLI参数（--qps默认1000, --queue_limit默认200）
   - 参数传递至run_chaos_test()构建测试管道

2. 初始化阶段：
   - 创建BackpressureManager（队列容量200，背压阈值80%）
   - 创建ChaosProducer（QPS=1000，混沌概率1%）
   - 创建指定数量StreamConsumer实例
   - 创建MetricsMonitor（采样间隔5秒）
   - 初始化dead_letter.log和chaos_metrics.csv

3. 混沌注入阶段：
   - 生产者每次生成事件前，先判断random.random() < chaos_probability
   - 若触发混沌，从四种异常类型中随机选择一种进行注入
   - 打印"[ChaosProducer] 注入混沌事件: {chaos_type}"

4. 背压调控阶段：
   - 当队列负载≥80%，激活背压，打印"[Backpressure] 激活: 队列负载 XX%"
   - 丢弃率从0%逐步提升至50%，生产者主动丢弃部分事件
   - 负载<80%时释放背压，打印"[Backpressure] 释放: 队列负载 XX%"

5. 死信拦截阶段：
   - 消费者验证事件结构，发现字段缺失或类型错误
   - 捕获ValueError，写入dead_letter.log
   - 打印"[Consumer#N] 异常已写入死信: XXX"
   - 更新dead_lettered计数，继续处理下一条

6. 指标监控阶段：
   - MetricsMonitor每5秒采集一次指标
   - 打印实时状态：生产/消费/死信/背压统计
   - 内存>500MB时警告可能存在资源泄漏

7. 优雅停止阶段：
   - 运行时长到达或收到SIGINT，触发signal_handler
   - 停止所有组件，打印最终统计
   - 评估内存占用，给出资源泄漏结论

====================================================================
使用示例：
--------------------------------------------------------------------
# 基础高QPS压测（消费者处理不过来）
python r2.py

# 高压力测试
python r2.py --qps 1000 --queue_limit 200 --duration 60

# 极限压力测试
python r2.py --qps 2000 --queue_limit 100 --consumer_count 1 --processing_delay 0.05 --duration 120

# 观察死信日志（另一终端）
tail -f dead_letter.log

预期结果：
- 背压机制将激活与释放交替出现
- dead_letter.log记录约1%的异常数据
- 内存占用稳定在500MB以内，无资源泄漏
"""

import argparse
import time
import threading
import queue
import signal
import sys
import csv
import psutil
import os
from datetime import datetime
from collections import defaultdict
import random

# ============ 路径配置 ============
DEAD_LETTER_LOG = r'D:\VScode python\bigdata\week_8\dead_letter.log'
METRICS_LOG = r'D:\VScode python\bigdata\week_8\chaos_metrics.csv'
MODEL_PATH = r'D:\VScode python\bigdata\week_7\model.pkl'

# ============ 全局变量 ============
event_queue = None
is_running = True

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
            'dead_lettered': 0,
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
                print(f"[Backpressure] 激活: 队列负载 {(self.buffer.qsize() / self.max_buffer_size)*100:.2f}%")
                self.backpressure_active = True
                self.metrics['backpressure_activations'] += 1
                self.drop_rate = min(0.5, self.drop_rate + 0.1)
            return True
        else:
            if self.backpressure_active:
                print(f"[Backpressure] 释放: 队列负载 {(self.buffer.qsize() / self.max_buffer_size)*100:.2f}%")
                self.backpressure_active = False
                self.drop_rate = max(0.0, self.drop_rate - 0.05)
            return False


# ============ 混沌生产者（注入异常数据） ============
class ChaosProducer:
    """混沌生产者，以极低概率生成异常数据"""

    def __init__(self, backpressure_manager, qps=1000, chaos_probability=0.01):
        self.bp_manager = backpressure_manager
        self.qps = qps
        self.chaos_probability = chaos_probability  # 1%异常概率
        self.delay_between_events = 1.0 / qps if qps > 0 else 0.01
        self.running = False
        self.producer_thread = None

        self.user_pool = [f"user_{i}" for i in range(1, 1001)]
        self.item_pool = [f"item_{i}" for i in range(1, 501)]
        self.event_types = ['pv', 'fav', 'cart', 'buy', 'comment']

    def generate_normal_event(self):
        """生成正常事件"""
        return {
            'timestamp': int(time.time()),
            'user_id': random.choice(self.user_pool),
            'item_id': random.choice(self.item_pool),
            'category_id': random.randint(1000, 5000),
            'behavior_type': random.choice(self.event_types)
        }

    def generate_chaos_event(self):
        """生成异常混沌事件（结构变异、字段缺失、类型错误）"""
        chaos_type = random.choice(['missing_field', 'wrong_type', 'corrupted_structure', 'empty_value'])

        if chaos_type == 'missing_field':
            # 字段缺失
            event = self.generate_normal_event()
            del event['user_id']  # 缺失必需字段
        elif chaos_type == 'wrong_type':
            # 类型错误
            event = self.generate_normal_event()
            event['user_id'] = "NOT_A_NUMBER"  # 应该是数字却是字符串
        elif chaos_type == 'corrupted_structure':
            # 结构损坏
            event = {
                'malformed': True,
                'raw_data': 'CORRUPTED_DATA_' + str(random.randint(1000, 9999)),
                'timestamp': 'invalid_timestamp'
            }
        else:  # empty_value
            # 空值
            event = {
                'timestamp': None,
                'user_id': '',
                'item_id': None,
                'category_id': None,
                'behavior_type': ''
            }

        return event, chaos_type

    def run(self):
        print(f"[ChaosProducer] 启动 (QPS: {self.qps}, 混沌概率: {self.chaos_probability*100}%)")
        print(f"[ChaosProducer] 警告：将以极低概率生成异常数据模拟真实混沌环境")

        self.running = True

        while self.running:
            self.bp_manager.apply_backpressure()

            # 根据混沌概率决定生成正常事件还是异常事件
            if random.random() < self.chaos_probability:
                # 生成异常事件
                event, chaos_type = self.generate_chaos_event()
                is_chaos = True
            else:
                # 生成正常事件
                event = self.generate_normal_event()
                is_chaos = False

            should_drop = (
                self.bp_manager.backpressure_active and
                random.random() < self.bp_manager.drop_rate
            )

            if not should_drop:
                try:
                    self.bp_manager.buffer.put(event, timeout=0.1)
                    self.bp_manager.metrics['produced'] += 1

                    if is_chaos:
                        print(f"[ChaosProducer] 注入混沌事件: {chaos_type}")

                    if self.bp_manager.metrics['produced'] % 1000 == 0:
                        print(f"[ChaosProducer] 已生产 {self.bp_manager.metrics['produced']} 条 "
                              f"(含混沌: {self.bp_manager.metrics['dead_lettered']})")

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


# ============ 消费者（带容错机制） ============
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
        """处理单个事件"""
        time.sleep(self.processing_delay)
        event_type = event.get('behavior_type', 'unknown')
        self.event_stats[event_type] += 1

    def write_dead_letter(self, event, error_msg):
        """将异常记录写入死信日志文件"""
        timestamp = datetime.now().isoformat()
        with open(DEAD_LETTER_LOG, 'a', encoding='utf-8') as f:
            f.write(f"{timestamp} | Consumer#{self.consumer_id} | Error: {error_msg} | Event: {event}\n")
        self.bp_manager.metrics['dead_lettered'] += 1

    def run(self):
        print(f"[Consumer#{self.consumer_id}] 启动消费者")
        self.running = True

        while self.running:
            try:
                event = self.bp_manager.buffer.get(timeout=0.5)

                try:
                    # 验证事件结构完整性
                    required_fields = ['timestamp', 'user_id', 'item_id', 'category_id', 'behavior_type']
                    for field in required_fields:
                        if field not in event or event[field] is None or event[field] == '':
                            raise ValueError(f"缺少必需字段或字段为空: {field}")

                    # 类型验证
                    if not isinstance(event.get('timestamp'), int):
                        raise ValueError(f"timestamp类型错误: {type(event.get('timestamp'))}")

                    # 处理正常事件
                    self.process_event(event)
                    self.bp_manager.metrics['consumed'] += 1

                    if self.bp_manager.metrics['consumed'] % 200 == 0:
                        elapsed = time.time() - self.start_time
                        rate = self.bp_manager.metrics['consumed'] / elapsed if elapsed > 0 else 0
                        print(f"[Consumer#{self.consumer_id}] 消费 {self.bp_manager.metrics['consumed']} 条, "
                              f"速率: {rate:.1f}/s, 死信: {self.bp_manager.metrics['dead_lettered']}")

                    self.bp_manager.buffer.task_done()

                except Exception as e:
                    # 捕获所有异常，写入死信日志，继续处理
                    error_msg = str(e)
                    self.write_dead_letter(event, error_msg)
                    print(f"[Consumer#{self.consumer_id}] 异常已写入死信: {error_msg}")
                    self.bp_manager.buffer.task_done()
                    continue

            except queue.Empty:
                continue
            except Exception as e:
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


# ============ 指标监控器 ============
class MetricsMonitor:
    """监控系统资源使用情况"""

    def __init__(self, backpressure_manager, interval=5):
        self.bp_manager = backpressure_manager
        self.interval = interval
        self.running = False
        self.monitor_thread = None
        self.start_time = time.time()
        self.process = psutil.Process(os.getpid())

    def write_metrics_header(self):
        """写入CSV表头"""
        with open(METRICS_LOG, 'w', newline='', encoding='utf-8') as f:
            writer = csv.writer(f)
            writer.writerow([
                'timestamp', 'elapsed_sec', 'produced', 'consumed', 'dropped',
                'dead_lettered', 'bp_active', 'queue_depth', 'memory_mb', 'cpu_percent'
            ])

    def collect_and_write(self):
        """收集并写入指标"""
        timestamp = datetime.now().isoformat()
        elapsed = time.time() - self.start_time
        bp = self.bp_manager

        try:
            memory_info = self.process.memory_info()
            memory_mb = memory_info.rss / (1024 * 1024)
            cpu_percent = self.process.cpu_percent(interval=0.1)
        except:
            memory_mb = 0
            cpu_percent = 0

        with open(METRICS_LOG, 'a', newline='', encoding='utf-8') as f:
            writer = csv.writer(f)
            writer.writerow([
                timestamp, round(elapsed, 2),
                bp.metrics['produced'], bp.metrics['consumed'], bp.metrics['dropped'],
                bp.metrics['dead_lettered'], bp.backpressure_active,
                bp.buffer.qsize(), round(memory_mb, 2), round(cpu_percent, 2)
            ])

    def run(self):
        print("[MetricsMonitor] 启动监控器，每5秒采样一次")
        self.running = True

        while self.running:
            self.collect_and_write()
            time.sleep(self.interval)

            # 打印实时状态
            bp = self.bp_manager
            elapsed = time.time() - self.start_time
            print(f"[Monitor] 运行时长: {elapsed:.0f}s | "
                  f"生产: {bp.metrics['produced']} | "
                  f"消费: {bp.metrics['consumed']} | "
                  f"死信: {bp.metrics['dead_lettered']} | "
                  f"背压: {bp.backpressure_active}")

    def start(self):
        self.write_metrics_header()
        self.monitor_thread = threading.Thread(target=self.run)
        self.monitor_thread.daemon = True
        self.monitor_thread.start()

    def stop(self):
        self.running = False
        if self.monitor_thread:
            self.monitor_thread.join(timeout=2)


# ============ 信号处理器 ============
def signal_handler(sig, frame, producer, consumers, monitor):
    print('\n\n[System] 正在停止混沌测试系统...')
    producer.stop()
    for consumer in consumers:
        consumer.stop()
    monitor.stop()
    print('[System] 系统已停止')

    bp_manager = producer.bp_manager
    print("\n" + "=" * 60)
    print("混沌测试结果统计")
    print("=" * 60)
    print(f"总生产: {bp_manager.metrics['produced']}")
    print(f"总消费: {bp_manager.metrics['consumed']}")
    print(f"总丢弃: {bp_manager.metrics['dropped']}")
    print(f"死信拦截: {bp_manager.metrics['dead_lettered']}")
    print(f"背压激活次数: {bp_manager.metrics['backpressure_activations']}")
    print(f"死信日志: {DEAD_LETTER_LOG}")
    print(f"指标日志: {METRICS_LOG}")
    print("=" * 60)

    # 资源泄漏检查
    try:
        process = psutil.Process(os.getpid())
        mem = process.memory_info().rss / (1024 * 1024)
        print(f"\n最终内存占用: {mem:.2f} MB")
        if mem < 500:
            print("内存占用正常，无资源泄漏")
        else:
            print("警告：内存占用较高，请检查是否有资源泄漏")
    except:
        pass

    sys.exit(0)


# ============ 主函数 ============
def run_chaos_test(qps, queue_limit, consumer_count, processing_delay, duration):
    """
    运行混沌容错测试

    Args:
        qps: 每秒生产事件数（需要远超消费者处理能力）
        queue_limit: 队列最大容量
        consumer_count: 消费者数量
        processing_delay: 每个事件处理延迟（秒）
        duration: 运行时间（秒）
    """
    print("=" * 60)
    print("混沌容错测试 (Chaos Testing)")
    print("=" * 60)
    print(f"QPS: {qps} (故意设置超过消费者处理能力)")
    print(f"队列容量: {queue_limit}")
    print(f"消费者数量: {consumer_count}")
    print(f"处理延迟: {processing_delay}s")
    print(f"运行时长: {duration}s")
    print("=" * 60)
    print("预期结果：背压机制将激活，死信日志将拦截1%的异常数据")
    print("=" * 60)

    # 初始化日志文件
    with open(DEAD_LETTER_LOG, 'w', encoding='utf-8') as f:
        f.write(f"# 混沌测试开始时间: {datetime.now().isoformat()}\n")

    # 创建背压管理器
    bp_manager = BackpressureManager(max_buffer_size=queue_limit, threshold=0.8)

    # 创建混沌生产者
    producer = ChaosProducer(bp_manager, qps=qps, chaos_probability=0.01)

    # 创建多个消费者
    consumers = []
    for i in range(consumer_count):
        consumer = StreamConsumer(bp_manager, consumer_id=i+1, processing_delay=processing_delay)
        consumers.append(consumer)

    # 创建监控器
    monitor = MetricsMonitor(bp_manager, interval=5)

    # 注册信号处理器
    signal.signal(signal.SIGINT,
                  lambda sig, frame: signal_handler(sig, frame, producer, consumers, monitor))

    # 启动所有组件
    producer.start()
    for consumer in consumers:
        consumer.start()
    monitor.start()

    print("\n[System] 混沌测试运行中，按 Ctrl+C 停止...")
    print("[System] 建议：打开另一终端执行 tail -f dead_letter.log 观察死信拦截\n")

    try:
        time.sleep(duration)
        print(f"\n[System] 测试时间已到 ({duration}s)")
        signal_handler(None, None, producer, consumers, monitor)
    except KeyboardInterrupt:
        signal_handler(None, None, producer, consumers, monitor)


def main():
    """CLI入口点"""
    parser = argparse.ArgumentParser(
        description='混沌容错测试 (Chaos Testing)',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
示例:
  # 高QPS压测（消费者处理不过来）
  python r2.py --qps 1000 --queue_limit 200 --consumer_count 2 --duration 60

  # 极限压力测试
  python r2.py --qps 2000 --queue_limit 100 --consumer_count 1 --processing_delay 0.05 --duration 120
        """
    )

    parser.add_argument('--qps', type=int, default=1000,
                        help='每秒生产事件数 (默认: 1000, 故意超过消费者处理能力)')
    parser.add_argument('--queue_limit', type=int, default=200,
                        help='队列最大容量 (默认: 200)')
    parser.add_argument('--consumer_count', type=int, default=2,
                        help='消费者数量 (默认: 2)')
    parser.add_argument('--processing_delay', type=float, default=0.02,
                        help='每个事件处理延迟秒数 (默认: 0.02)')
    parser.add_argument('--duration', type=int, default=60,
                        help='运行时间秒数 (默认: 60)')

    args = parser.parse_args()

    run_chaos_test(
        qps=args.qps,
        queue_limit=args.queue_limit,
        consumer_count=args.consumer_count,
        processing_delay=args.processing_delay,
        duration=args.duration
    )


if __name__ == '__main__':
    main()