import random
import datetime
import uuid
from typing import List, Dict, Optional
import polars as pl
import time


class RealTimeEventGenerator:
    """
    用于生成模拟的用户行为事件，包括浏览(view)、加购物车(cart)和购买(purchase)等行为
    """
    def __init__(self, seed: Optional[int] = None):
        """
        初始化事件生成器
        Args:
            seed: 随机种子，用于结果复现
        """
        if seed:
            random.seed(seed)
        
        # 定义用户和商品池
        self.user_pool = [f"user_{i}" for i in range(1, 1001)]  # 1000个用户
        self.item_pool = [f"item_{i}" for i in range(1, 5001)]  # 5000个商品
        self.behavior_types = ['view', 'cart', 'purchase']
        self.behavior_probabilities = [0.80, 0.15, 0.05]  # 对应的概率分布
        
        # 记录用户行为历史，用于保证业务逻辑自洽
        self.user_behavior_history = {}
    
    def _generate_session_id(self, user_id: str) -> str:
        """
        为用户生成会话ID
        
        Args:
            user_id: 用户ID
            
        Returns:
            会话ID
        """
        return f"{user_id}_sess_{int(time.time())}_{str(uuid.uuid4())[:8]}"
    
    def _has_prerequisite_behavior(self, user_id: str, behavior_type: str) -> bool:
        """
        检查用户是否具备前置行为（特别是对于purchase行为）
        
        Args:
            user_id: 用户ID
            behavior_type: 行为类型
            
        Returns:
            是否具备前置行为
        """
        if behavior_type == 'view':
            return True  # view不需要前置行为
        elif behavior_type == 'cart':
            return True  # cart只需要有用户即可
        elif behavior_type == 'purchase':
            # purchase需要用户之前有过view行为
            user_history = self.user_behavior_history.get(user_id, {}).get('behaviors', [])
            return 'view' in user_history
        
        return True
    
    def _select_behavior_type(self, user_id: str) -> str:
        """
        根据概率和业务逻辑选择行为类型
        
        Args:
            user_id: 用户ID
            
        Returns:
            行为类型
        """
        # 如果是purchase且用户没有前置view行为，则调整概率分布
        if not self._has_prerequisite_behavior(user_id, 'purchase'):
            # 增加view的概率，但仍然允许小概率生成purchase
            adjusted_probs = [0.90, 0.09, 0.01]  # 降低purchase概率但仍有可能生成
            return random.choices(self.behavior_types, weights=adjusted_probs, k=1)[0]
        
        # 使用标准概率分布
        return random.choices(self.behavior_types, weights=self.behavior_probabilities, k=1)[0]
    
    def generate_event(self) -> Dict[str, any]:
        """
        生成单个事件
        
        Returns:
            包含事件信息的字典
        """
        # 随机选择用户和商品
        user_id = random.choice(self.user_pool)
        item_id = random.choice(self.item_pool)
        
        # 选择行为类型
        behavior_type = self._select_behavior_type(user_id)
        
        # 获取或创建会话ID
        user_info = self.user_behavior_history.get(user_id, {})
        session_id = user_info.get('current_session')
        
        if not session_id:
            session_id = self._generate_session_id(user_id)
            self.user_behavior_history[user_id] = {
                'current_session': session_id,
                'behaviors': []
            }
        elif len(self.user_behavior_history[user_id]['behaviors']) > 10:
            # 如果行为过多，可能开启新会话
            if random.random() < 0.3:  # 30%概率开启新会话
                session_id = self._generate_session_id(user_id)
                self.user_behavior_history[user_id]['current_session'] = session_id
                self.user_behavior_history[user_id]['behaviors'] = []  # 清空行为记录
        
        # 创建事件时间（当前时间）
        event_time = datetime.datetime.now(datetime.timezone.utc).isoformat()
        
        # 记录用户行为
        if user_id not in self.user_behavior_history:
            self.user_behavior_history[user_id] = {
                'current_session': session_id,
                'behaviors': []
            }
        
        self.user_behavior_history[user_id]['behaviors'].append(behavior_type)
        
        # 构建事件对象
        event = {
            'event_time': event_time,
            'user_id': user_id,
            'item_id': item_id,
            'behavior_type': behavior_type,
            'session_id': session_id
        }
        
        return event
    
    def generate_events_batch(self, count: int) -> List[Dict[str, any]]:
        """
        批量生成事件
        
        Args:
            count: 生成事件数量
            
        Returns:
            事件列表
        """
        events = []
        for _ in range(count):
            events.append(self.generate_event())
        return events
    
    def export_schema_documentation(self) -> str:
        """
        返回指向Schema文档的说明
        
        Returns:
            指向外部Markdown文档的说明文本
        """
        return "Schema文档请参见同目录下的 EVENT_SCHEMA.md 文件"


def main():
    """
    主函数：演示实时事件生成器的使用
    """
    print("🚀 初始化实时事件生成器...")
    generator = RealTimeEventGenerator(seed=42)
    
    print(f"\n📋 事件模型 Schema: {generator.export_schema_documentation()}")
    
    print("\n🔍 生成示例事件...")
    # 生成一些示例事件
    sample_events = generator.generate_events_batch(5)
    
    for i, event in enumerate(sample_events, 1):
        print(f"\n事件 #{i}:")
        print(f"  时间: {event['event_time']}")
        print(f"  用户: {event['user_id']}")
        print(f"  商品: {event['item_id']}")
        print(f"  行为: {event['behavior_type']}")
        print(f"  会话: {event['session_id']}")
    
    print("\n📊 统计最近生成的事件行为分布...")
    behavior_counts = {'view': 0, 'cart': 0, 'purchase': 0}
    recent_events = generator.generate_events_batch(1000)
    
    for event in recent_events:
        behavior_counts[event['behavior_type']] += 1
    
    total_events = sum(behavior_counts.values())
    for behavior, count in behavior_counts.items():
        percentage = (count / total_events) * 100 if total_events > 0 else 0
        print(f"  {behavior}: {count} 次 ({percentage:.2f}%)")
    
    print(f"\n📈 总共生成了 {total_events} 个事件")


if __name__ == "__main__":
    main()