"""
任务三：里程碑交付物 README_M2.md 的设计

====================================================================
代码功能概述：
--------------------------------------------------------------------
本模块生成Milestone 2的里程碑交付物技术文档，采用Markdown格式编写，支持
Mermaid语法渲染架构图。文档包含：实时数据流向与控制架构图（体现Producer
生成逻辑、Queue中间件的背压机制、Consumer异常拦截与死信降级、模型特征预测）、
处理流程时序图、完整的启动手册，确保评委能够直接依据README通过一键式命令
启动流处理管线。

====================================================================
核心架构图说明：
--------------------------------------------------------------------
1. 数据流架构图（flowchart）：
   - Producer subgraph: 事件生成器 -> 混沌注入模块 -> 背压调控
   - Queue subgraph: 缓冲区 + 背压阈值判定(80%) + 丢弃率调控(0%~50%)
   - Consumer subgraph: 事件验证 -> 特征提取 -> 模型推理 -> 结果持久化
   - DLQ subgraph: 异常拦截 -> dead_letter.log

2. 处理流程时序图（sequenceDiagram）：
   - 展示Producer生成事件 -> Queue检查负载 -> 背压激活/释放
   - Consumer接收事件 -> 有效则处理，异常则写入死信
   - 强调"流处理永不宕机"的核心特性

====================================================================
启动手册说明：
--------------------------------------------------------------------
本文档提供三种运行模式：

模式一：基础工业级Pipeline
  python r1.py --qps 100 --queue_limit 500 --duration 30
  - CLI命令行编排，支持可配置参数
  - 容错机制与死信降级

模式二：混沌容错测试
  python r2.py --qps 1000 --queue_limit 200 --duration 60
  - 1%概率注入异常数据
  - 背压机制激活与恢复交替
  - 资源泄漏监控

模式三：极限压力测试（10分钟）
  python r2.py --qps 1000 --duration 600
  - 同时监控: tail -f dead_letter.log
  - 观察背压激活日志与恢复日志交替
  - 验证内存占用是否稳定收敛

====================================================================
使用示例：
--------------------------------------------------------------------
# 生成README文档
python r3.py

# 验证生成的文档
cat README_M2.md
"""

import os

# ============ 文档内容 ============
README_CONTENT = '''# Milestone 2: 实时流处理管道 (M2)

## 项目概述

本项目实现了一套"数据模拟产生 -> 队列缓存解耦 -> 背压调控 -> 实时模型推理打标"的小型数据流架构，作为大数据分析课程Milestone 2的交付物。

**核心功能：**
- CLI命令行驱动的高可配置流处理启动入口
- 生产者-消费者模式的数据流处理
- 背压机制防止系统过载
- 死信队列(DLQ)容错处理异常数据
- 混沌测试验证系统鲁棒性

---

## 系统架构图

### 数据流架构

```mermaid
flowchart TB
    subgraph Producer["📤 生产者 (Producer)"]
        P1[事件生成器]
        P2[混沌注入模块<br/>1%异常概率]
        P3[背压调控]
    end

    subgraph Queue["📥 队列中间件 (Queue with Backpressure)"]
        Q1[(无限/有限<br/>缓冲区)]
        BP1{背压阈值<br/>80%}
        BP2[丢弃率调控<br/>0%~50%]
    end

    subgraph Consumer["📥 消费者 (Consumer)"]
        C1[事件验证]
        C2[特征提取]
        C3[模型推理]
        C4[结果持久化]
    end

    subgraph DLQ["💀 死信队列 (Dead Letter Queue)"]
        DL1[异常拦截]
        DL2[dead_letter.log]
    end

    P1 --> P2
    P2 --> P3
    P3 --> Q1
    Q1 --> BP1
    BP1 -->|负载 >= 80%| BP2
    BP2 -->|drop_rate| Q1
    BP1 -->|负载 < 80%| C1

    C1 -->|正常事件| C2
    C1 -->|异常数据| DL1
    C2 --> C3
    C3 --> C4

    DL1 --> DL2
```

### 处理流程时序图

```mermaid
sequenceDiagram
    participant P as Producer
    participant Q as Queue
    participant BP as Backpressure
    participant C as Consumer
    participant DLQ as Dead Letter

    P->>Q: 生成事件
    Q->>BP: 检查队列负载

    alt 负载 >= 80%
        BP->>P: 激活背压
        BP->>Q: 提高丢弃率
        P-->>Q: 丢弃部分事件
    end

    Q->>C: 传递事件

    alt 事件有效
        C->>C: 处理事件
        C->>Q: task_done()
    else 事件异常
        C->>DLQ: 写入死信日志
        DLQ->>DLQ: 追加到dead_letter.log
        C->>Q: task_done()
    end

    Note over P,C: 流处理永不宕机
```

---

## 快速启动

### 环境要求
- Python 3.8+
- 依赖包: `pip install -r requirements_m2.txt`

### 基础运行

```bash
# 任务一：工业级Pipeline启动
python r1.py --qps 100 --queue_limit 500 --duration 30

# 任务二：混沌容错测试（高压力）
python r2.py --qps 1000 --queue_limit 200 --duration 60

# 参数说明
# --qps: 每秒生产事件数
# --queue_limit: 队列最大容量
# --consumer_count: 消费者数量
# --processing_delay: 处理延迟(秒)
# --duration: 运行时间(秒)
```

### 监控死信日志

```bash
# 终端1: 启动压测
python r2.py --qps 1000 --duration 120

# 终端2: 观察死信拦截
tail -f dead_letter.log
```

---

## 核心模块说明

### r1.py - 工业级Pipeline

**功能：**
- CLI命令行编排（argparse）
- 容错机制与死信降级
- 背压管理器防止系统过载

**关键代码片段：**

```python
# CLI参数解析
parser.add_argument('--qps', type=int, default=100)
parser.add_argument('--queue_limit', type=int, default=500)

# 死信降级处理
try:
    self.process_event(event)
except Exception as e:
    self.write_dead_letter(event, str(e))
    # 永不崩溃，继续处理下一条
```

### r2.py - 混沌容错测试

**功能：**
- 1%概率注入异常数据（字段缺失、类型错误、结构损坏）
- 长时高负载抗压测试
- 资源泄漏监控

**混沌事件类型：**
| 类型 | 描述 |
|------|------|
| missing_field | 缺少必需字段 |
| wrong_type | 字段类型错误 |
| corrupted_structure | 结构损坏 |
| empty_value | 字段为空值 |

---

## 指标说明

### 系统指标 (chaos_metrics.csv)

| 字段 | 说明 |
|------|------|
| produced | 总生产事件数 |
| consumed | 总消费事件数 |
| dropped | 因背压丢弃的事件数 |
| dead_lettered | 死信拦截的异常事件数 |
| bp_active | 背压是否激活 |
| queue_depth | 当前队列深度 |
| memory_mb | 内存占用(MB) |
| cpu_percent | CPU占用率 |

### 背压机制

```
阈值: 80% 队列负载
  - 触发: 丢弃率提升至最高50%
  - 恢复: 负载降至阈值以下，丢弃率逐步回调
```

---

## 测试验证

### 预期结果

1. **正常负载测试**
   - 背压偶发激活
   - 死信拦截少量异常
   - 内存占用稳定

2. **极限压力测试 (10分钟)**
   - 背压持续激活与恢复交替
   - 系统无崩溃
   - 内存占用收敛稳定

### 验证命令

```bash
# 检查内存是否稳定（无泄漏）
python r2.py --qps 1000 --duration 600
# 观察内存占用是否在500MB以内

# 检查死信是否正常记录
cat dead_letter.log | head -20
```

---

## 文件结构

```
week_8/
├── r1.py              # 任务一：工业级Pipeline
├── r2.py              # 任务二：混沌容错测试
├── r3.py              # 本文档生成器
├── dead_letter.log    # 死信日志（运行后生成）
├── chaos_metrics.csv  # 监控指标（运行后生成）
└── README_M2.md       # 本文档
```

---

## 工程思考（AI协作）

### 吞吐与准确性的两难

如果业务部门提出新需求："流预测精度不够，需要在毫秒级预测时额外对数据库进行全表扫描检索用户过去两年的所有退款画像，单次查询耗时3秒"

**推演后果：**
1. 单节点Consumer处理循环被3秒阻塞
2. 队列快速饱和
3. 背压机制被迫以极高丢弃率工作
4. 整体吞吐量从毫秒级降至秒级
5. 系统名存实亡

### 破局方案：维度查找策略

| 方案 | 原理 | 适用场景 |
|------|------|----------|
| 异步I/O | 查询与处理并行，不阻塞主循环 | 低频查询场景 |
| Redis缓存映射 | 预计算热点用户画像，毫秒级响应 | 高频重复用户 |
| 离线特征预物化 | 宽表预JOIN，查询只需简单过滤 | 历史数据稳定场景 |
| 旁路缓冲队列 | 慢查询入专门队列，异步回写结果 | 非实时性要求场景 |

**推荐方案：** 对于本系统的高频流处理场景，建议采用"Redis缓存映射+离线预物化"结合的方案，将用户画像查询从毫秒级阻塞变为缓存命中。

---

## 后续里程碑预告

恭喜大家完成了M1离线批处理与M2实时流处理两个核心里程碑。

**M3预告：** 大语言模型非结构化数据处理 (LLM特征与意图提取)
- 数据不再仅是整齐的二维表格
- 而是错综复杂的自然语言文本特征

---

*本文档由AI辅助生成 | Milestone 2 - M2 交付物*
'''

# ============ 生成README ============
def generate_readme():
    output_path = r'D:\VScode python\bigdata\week_8\README_M2.md'

    with open(output_path, 'w', encoding='utf-8') as f:
        f.write(README_CONTENT)

    print(f"README_M2.md 已生成: {output_path}")
    print("\n" + "=" * 60)
    print("文档内容包括:")
    print("  1. 系统架构图 (Mermaid flowcharts)")
    print("  2. 处理流程时序图 (Mermaid sequence)")
    print("  3. 快速启动指南")
    print("  4. 核心模块说明")
    print("  5. 指标说明")
    print("  6. 测试验证指南")
    print("  7. AI协作工程思考")
    print("=" * 60)


def main():
    print("=" * 60)
    print("任务三：生成 M2 里程碑交付文档")
    print("=" * 60)
    generate_readme()
    print("\n完成！请查看 README_M2.md")


if __name__ == '__main__':
    main()