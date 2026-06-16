import time
import threading
import queue
import signal
import sys
import random
import csv
import os


class MetricsCollector:
    def __init__(self, buffer_queue, bp_manager, experiment_params, output_file="4.csv"):
        self.buffer_queue = buffer_queue
        self.bp_manager = bp_manager
        self.experiment_params = experiment_params
        self.output_file = output_file
        self.running = False
        self.start_time = time.time()

        if os.path.exists(self.output_file):
            os.remove(self.output_file)

        with open(self.output_file, 'w', newline='', encoding='utf-8') as f:
            fieldnames = ['timestamp', 'elapsed_sec', 'queue_depth', 'max_capacity',
                          'load_pct', 'producer_rate', 'consumer_time', 'n_consumers', 'backpressure_on']
            csv.DictWriter(f, fieldnames=fieldnames).writeheader()

    def collect_and_write(self):
        ts = time.time()
        elapsed = ts - self.start_time
        depth = self.buffer_queue.qsize()
        max_cap = self.bp_manager.max_buffer_size
        load = depth / max_cap if max_cap > 0 else 0.0
        base_rate = self.experiment_params['production_rate']
        proc_delay = self.experiment_params['processing_delay']
        n_cons = self.experiment_params['consumer_count']
        bp_on = self.bp_manager.backpressure_active

        if max_cap == float('inf'):
            max_cap = -1
            load = 0.0

        data = {
            'timestamp': ts,
            'elapsed_sec': round(elapsed, 3),
            'queue_depth': depth,
            'max_capacity': max_cap,
            'load_pct': round(load, 4),
            'producer_rate': base_rate,
            'consumer_time': proc_delay,
            'n_consumers': n_cons,
            'backpressure_on': bp_on
        }

        with open(self.output_file, 'a', newline='', encoding='utf-8') as f:
            fieldnames = ['timestamp', 'elapsed_sec', 'queue_depth', 'max_capacity',
                          'load_pct', 'producer_rate', 'consumer_time', 'n_consumers', 'backpressure_on']
            csv.DictWriter(f, fieldnames=fieldnames).writerow(data)

    def run(self):
        self.running = True
        while self.running:
            self.collect_and_write()
            time.sleep(0.5)

    def start(self):
        t = threading.Thread(target=self.run)
        t.daemon = True
        t.start()

    def stop(self):
        self.running = False


class BackpressureManager:
    def __init__(self, max_buffer_size=100):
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
                print(f"⚠️ 背压激活 {load:.1%}")
                self.backpressure_active = True
                self.metrics['backpressure_activations'] += 1
            return True
        elif load <= self.LOW and self.backpressure_active:
            print(f"✅ 背压解除 {load:.1%}")
            self.backpressure_active = False
            return False
        return self.backpressure_active


class StreamProducer:
    def __init__(self, bp_manager, base_rate=4, pattern="stable", jitter_factor=0.0,
                 burst_multiplier=1.0, burst_interval=4.0, burst_duration=1.0):
        self.bp_manager = bp_manager
        self.base_rate = base_rate
        self.pattern = pattern
        self.jitter_factor = jitter_factor
        self.burst_multiplier = burst_multiplier
        self.burst_interval = burst_interval
        self.burst_duration = burst_duration

        self.base_delay = 1.0 / base_rate if base_rate > 0 else 0.1
        self.current_delay = self.base_delay
        self.max_delay = self.base_delay * 16
        self.running = False
        self.start_time = time.time()

    def get_current_delay(self):
        elapsed = time.time() - self.start_time

        if self.pattern == "jitter":
            base = 1.0 / self.base_rate
            return base * random.uniform(1 - self.jitter_factor, 1 + self.jitter_factor)

        elif self.pattern == "burst":
            cycle_pos = elapsed % self.burst_interval
            in_burst = cycle_pos < self.burst_duration
            rate = self.base_rate * self.burst_multiplier if in_burst else self.base_rate
            return 1.0 / rate

        else:
            return 1.0 / self.base_rate

    def run(self):
        self.running = True
        while self.running:
            self.bp_manager.check_water_level()
            bp_active = self.bp_manager.backpressure_active

            if bp_active:
                self.current_delay = min(self.current_delay * 2, self.max_delay)
            else:
                self.current_delay = max(self.current_delay / 2, self.base_delay)

            try:
                self.bp_manager.buffer.put(1, timeout=0.1)
                self.bp_manager.metrics['produced'] += 1
            except queue.Full:
                self.bp_manager.metrics['dropped'] += 1

            actual_delay = self.get_current_delay()
            time.sleep(actual_delay)

    def start(self):
        t = threading.Thread(target=self.run)
        t.daemon = True
        t.start()

    def stop(self):
        self.running = False


class StreamConsumer:
    def __init__(self, bp_manager, processing_delay=0.2, consumer_id=0):
        self.bp_manager = bp_manager
        self.processing_delay = processing_delay
        self.consumer_id = consumer_id
        self.running = False

    def run(self):
        self.running = True
        while self.running:
            try:
                self.bp_manager.buffer.get(timeout=0.5)
                time.sleep(self.processing_delay)
                self.bp_manager.metrics['consumed'] += 1
                self.bp_manager.buffer.task_done()
            except queue.Empty:
                continue

    def start(self):
        t = threading.Thread(target=self.run)
        t.daemon = True
        t.start()

    def stop(self):
        self.running = False


def signal_handler(sig, frame, producer, consumers, metrics):
    print("\n🛑 停止中")
    producer.stop()
    for c in consumers:
        c.stop()
    metrics.stop()
    m = producer.bp_manager.metrics
    print(f"生产:{m['produced']} 消费:{m['consumed']} 丢弃:{m['dropped']} 队列:{producer.bp_manager.buffer.qsize()}")
    sys.exit(0)


def run_task3(pattern="stable", jitter_factor=0.0, burst_multiplier=1.0, burst_duration=1.0, duration=15):
    buffer_size = 100
    base_rate = 4
    processing_delay = 0.2
    consumer_count = 1

    print(f"\n🎯 Task 3 Experiment: {pattern}")
    bp_manager = BackpressureManager(max_buffer_size=buffer_size)

    experiment_params = {
        'production_rate': base_rate,
        'processing_delay': processing_delay,
        'consumer_count': consumer_count
    }

    producer = StreamProducer(
        bp_manager,
        base_rate=base_rate,
        pattern=pattern,
        jitter_factor=jitter_factor,
        burst_multiplier=burst_multiplier,
        burst_interval=4.0,
        burst_duration=burst_duration
    )

    consumers = [StreamConsumer(bp_manager, processing_delay, i + 1) for i in range(consumer_count)]
    metrics = MetricsCollector(bp_manager.buffer, bp_manager, experiment_params)

    signal.signal(signal.SIGINT, lambda sig, frame: signal_handler(sig, frame, producer, consumers, metrics))

    producer.start()
    for c in consumers:
        c.start()
    metrics.start()

    time.sleep(duration)
    signal_handler(None, None, producer, consumers, metrics)


def main():
    # 任务3 4组实验，依次运行
    print("=== 基线：无扰动 ===")
    #run_task3(pattern="stable", duration=15)

    print("=== 均匀抖动 jitter_factor=0.9 ===")
    #run_task3(pattern="jitter", jitter_factor=0.9, duration=15)

    print("=== 温和突发 2x，4s周期，突发1s ===")
    #run_task3(pattern="burst", burst_multiplier=2, burst_duration=1.0, duration=15)

    print("=== 激烈突发 4x，4s周期，突发1.5s ===")
    run_task3(pattern="burst", burst_multiplier=4, burst_duration=1.5, duration=15)


if __name__ == "__main__":
    main()