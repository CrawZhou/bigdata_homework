import time
import json
import os
from collections import defaultdict

class LogMonitor:
    def __init__(self, log_file="streaming_logs.jsonl", interval=10):
        self.log_file = log_file
        self.interval = interval  # 统计窗口10秒
        self.last_pos = 0  # 记录文件读取位置
        self.stats = defaultdict(int)  # 行为统计
        self.window_start = time.time()

    def read_new_lines(self):
        """实时读取文件新增的行（tail -f核心逻辑）"""
        if not os.path.exists(self.log_file):
            return []
        
        with open(self.log_file, 'r', encoding='utf-8') as f:
            f.seek(self.last_pos)
            new_lines = f.readlines()
            self.last_pos = f.tell()
        
        # 过滤空行
        return [line.strip() for line in new_lines if line.strip()]

    def parse_log(self, line):
        """解析JSON日志，统计点击(view)和购买(purchase)"""
        try:
            data = json.loads(line)
            behavior = data.get("behavior_type")
            if behavior == "view":
                self.stats["click"] += 1
            elif behavior == "purchase":
                self.stats["purchase"] += 1
        except json.JSONDecodeError:
            # 忽略格式错误的日志
            pass

    def run(self):
        print("=" * 50)
        print("📊 实时日志观察器启动")
        print(f"监听文件：{self.log_file}")
        print(f"统计窗口：每10秒")
        print("按 Ctrl+C 停止")
        print("=" * 50)

        # 初始化文件位置（跳过旧数据）
        if os.path.exists(self.log_file):
            self.last_pos = os.path.getsize(self.log_file)

        try:
            while True:
                # 1. 读取新增日志
                new_lines = self.read_new_lines()
                for line in new_lines:
                    self.parse_log(line)

                # 2. 每10秒打印统计结果
                now = time.time()
                if now - self.window_start >= self.interval:
                    print(f"\n⏱️ 【{int(now)}】10秒统计结果：")
                    print(f"✅ 新增点击数(view)：{self.stats['click']}")
                    print(f"✅ 新增购买数(purchase)：{self.stats['purchase']}")
                    print(f"📌 总计行为：{self.stats['click'] + self.stats['purchase']}")
                    # 重置窗口
                    self.stats.clear()
                    self.window_start = now

                # 降低CPU占用
                time.sleep(0.2)

        except KeyboardInterrupt:
            print("\n🛑 观察器已停止")

if __name__ == "__main__":
    monitor = LogMonitor()
    monitor.run()