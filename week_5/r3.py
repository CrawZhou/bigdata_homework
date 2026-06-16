import json
import time
import random
import signal
import sys
from datetime import datetime
import numpy as np
import os


class DataProducer:
    """
    数据模拟器（Producer）
    
    模拟真实的电商行为日志，按照指定Schema生成JSON格式数据，
    并以流式方式写入到本地文件中
    """
    
    def __init__(self, output_file="streaming_logs.jsonl"):
        """
        初始化数据生产者
        
        Args:
            output_file: 输出文件路径
        """
        self.output_file = output_file
        self.running = False
        
        # 定义用户和商品池
        self.user_pool = [f"user_{i}" for i in range(1, 1001)]  # 1000个用户
        # 为了模拟长尾分布，创建一个包含爆款商品的商品池
        self.create_weighted_item_pool()
        
        # 行为类型及其权重
        self.behavior_weights = {
            'view': 0.80,
            'cart': 0.15,
            'purchase': 0.05
        }
        
        # 注册信号处理器，以便优雅地停止程序
        signal.signal(signal.SIGINT, self.signal_handler)
    
    def create_weighted_item_pool(self):
        """
        创建加权商品池，模拟长尾分布
        20%的商品将获得80%的访问量
        """
        total_items = 5000
        # 20%的商品（爆款）数量
        hot_item_ratio = 0.2
        hot_item_count = int(total_items * hot_item_ratio)
        # 80%的普通商品数量
        regular_item_count = total_items - hot_item_count
        
        # 创建商品池，前20%是热门商品，后80%是普通商品
        self.hot_items = [f"item_{i}" for i in range(1, hot_item_count + 1)]
        self.regular_items = [f"item_{i}" for i in range(hot_item_count + 1, total_items + 1)]
        
        # 创建权重数组，热门商品权重更高
        hot_item_weights = [0.8 / hot_item_count] * hot_item_count
        regular_item_weights = [0.2 / regular_item_count] * regular_item_count
        self.item_weights = hot_item_weights + regular_item_weights
        
        # 合并商品池
        self.item_pool = self.hot_items + self.regular_items
    
    def select_behavior_type(self):
        """
        根据权重选择行为类型
        
        Returns:
            行为类型字符串
        """
        behaviors = list(self.behavior_weights.keys())
        weights = list(self.behavior_weights.values())
        return random.choices(behaviors, weights=weights, k=1)[0]
    
    def select_item_with_zipf(self):
        """
        使用Zipf分布选择商品，模拟长尾效应
        
        Returns:
            选中的商品ID
        """
        # 使用numpy的zipf分布来模拟长尾
        # 生成一个zipf随机数，然后映射到我们的商品池中
        a = 1.5  # zipf分布的参数，a > 1
        idx = np.random.zipf(a)
        # 确保索引在范围内
        idx = min(idx, len(self.item_pool)) - 1
        return self.item_pool[idx]
    
    def select_item_with_weighted_choice(self):
        """
        使用加权选择选择商品
        
        Returns:
            选中的商品ID
        """
        return random.choices(self.item_pool, weights=self.item_weights, k=1)[0]
    
    def generate_event(self):
        """
        生成单个事件
        
        Returns:
            包含事件信息的字典
        """
        # 随机选择用户和商品
        user_id = random.choice(self.user_pool)
        # 使用加权选择来模拟长尾分布
        item_id = self.select_item_with_weighted_choice()
        
        # 选择行为类型
        behavior_type = self.select_behavior_type()
        
        # 生成会话ID
        session_id = f"{user_id}_sess_{int(time.time())}_{random.randint(1000, 9999)}"
        
        # 创建事件时间（当前时间）
        event_time = datetime.now().isoformat()
        
        # 构建事件对象
        event = {
            'event_time': event_time,
            'user_id': user_id,
            'item_id': item_id,
            'behavior_type': behavior_type,
            'session_id': session_id
        }
        
        return event
    
    def signal_handler(self, sig, frame):
        """
        信号处理器，用于优雅地停止程序
        """
        print('\n\n🛑 正在停止数据生成器...')
        self.running = False
        print('✅ 数据生成器已停止')
        sys.exit(0)
    
    def run(self):
        """
        运行数据生成器
        """
        print("🚀 启动数据模拟器...")
        print(f"📁 输出文件: {self.output_file}")
        print("📊 行为类型权重: view(80%), cart(15%), purchase(5%)")
        print("🔥 商品分布: 20%的热门商品占80%流量")
        print("⌨️  按 Ctrl+C 优雅停止程序")
        print("-" * 50)
        
        self.running = True
        record_count = 0
        last_second = time.time()
        records_this_second = 0
        
        while self.running:
            # 每秒生成10-50条记录
            current_time = time.time()
            
            # 如果还没到下一秒，继续添加记录
            if current_time - last_second < 1.0:
                # 计算本秒还需要生成多少条记录
                target_per_sec = random.randint(10, 50)
                
                if records_this_second < target_per_sec:
                    # 生成事件
                    event = self.generate_event()
                    
                    # 写入到文件
                    try:
                        with open(self.output_file, 'a', encoding='utf-8') as f:
                            f.write(json.dumps(event, ensure_ascii=False) + '\n')
                        
                        record_count += 1
                        records_this_second += 1
                    except IOError as e:
                        print(f"❌ 写入文件时出错: {e}")
                        continue
                else:
                    # 已达到本秒目标，等待下一秒
                    time.sleep(0.01)
            else:
                # 新的一秒开始
                print(f"⏰ [{datetime.now().strftime('%H:%M:%S')}] "
                      f"本秒生成 {records_this_second} 条记录，总计 {record_count} 条")
                
                last_second = current_time
                records_this_second = 0
                
                # 小休一下，避免过于频繁的循环
                time.sleep(0.01)


def main():
    """
    主函数：启动数据生产者
    """
    producer = DataProducer(output_file="streaming_logs.jsonl")
    producer.run()


if __name__ == "__main__":
    main()