# 大数据分析看板 (BigData Analytics Dashboard)

一款基于**轻量级高性能数据栈 + 大语言模型 API**的高校课程实验交付项目，涵盖从数据清洗、离线批处理、实时流处理到 LLM 特征提取、模型训练与可视化的完整大数据处理链路。

---

## 1. 项目简介与特色 (Project Overview & Features)

### 1.1 项目定位

本项目是面向大数据分析课程的综合实验系统，旨在展示如何将 Polars/DuckDB 等高性能数据处理工具、FastAPI 前后端分离架构与大语言模型（LLM）能力整合为一套完整的实时数据管道与可视化看板。

### 1.2 核心特色

| 特色 | 说明 |
|------|------|
| **千万级脱敏日志极速 ETL** | 基于 Polars 的 M1DataPipeline 支持亿行级数据的清洗、去重与会话识别，SHA256 用户 ID 脱敏 |
| **流式背压管道与 ML/LLM 实时特征预测** | M2 流处理管道集成背压机制（80% 阈值激活）+ 混沌容错测试，LLM 异步并发特征提取加速 13 倍 |
| **高并发大模型调用容错设计** | Semaphore 限流 20 并发 + Tenacity 指数退避重试 + 死信队列降级，保证 API 不稳定环境下的系统稳定性 |
| **前后端解耦的动态可视化看板** | FastAPI + ECharts 实现品类分布、情感堆叠图、散点刷选联动与评论检索的实时可视化 |

---

## 2. 系统架构与数据流拓扑 (System Architecture)

```mermaid
flowchart TB
    subgraph DataSources["数据来源"]
        CSV[("CSV 数据源")]
        Simulated[("流式模拟器")]
    end

    subgraph Processing["流式处理层"]
        Producer["StreamProducer<br/>(QPS 控制)"]
        BPManager["BackpressureManager<br/>(80% 阈值)"]
        Consumer["StreamConsumer<br/>(并发消费)"]
        DeadLetter["Dead Letter Log"]
    end

    subgraph FeatureEng["特征工程层"]
        TFIDF["TF-IDF 向量化"]
        LLM["MiniMax LLM<br/>特征提取"]
        Fusion["特征融合<br/>(TF-IDF + LLM)"]
    end

    subgraph Storage["存储层"]
        DuckDB[(DuckDB)]
        Parquet[("Parquet")]
        CSV_Out[("CSV")]
    end

    subgraph APIService["API 服务层"]
        FastAPI["FastAPI Server<br/>(port 8000)"]
        Health["/api/health"]
        Category["/api/category-distribution"]
        Sentiment["/api/sentiment-overview"]
        Reviews["/api/reviews"]
        Scatter["/api/sentiment-scatter"]
    end

    subgraph Frontend["前端可视化"]
        ECharts["ECharts 可视化"]
        CategoryChart["品类分布图"]
        SentimentChart["情感堆叠图"]
        ScatterChart["散点刷选图"]
        ReviewPanel["评论列表"]
    end

    CSV --> Processing
    Simulated --> Producer
    Producer --> BPManager
    BPManager --> Consumer
    Consumer --> DeadLetter
    Consumer --> Storage

    CSV --> TFIDF
    TFIDF --> Fusion
    LLM --> Fusion
    Fusion --> Storage

    Storage --> FastAPI
    FastAPI --> Health
    FastAPI --> Category
    FastAPI --> Sentiment
    FastAPI --> Reviews
    FastAPI --> Scatter

    Category --> CategoryChart
    Sentiment --> SentimentChart
    Scatter --> ScatterChart
    Reviews --> ReviewPanel

    CategoryChart --> ECharts
    SentimentChart --> ECharts
    ScatterChart --> ECharts
    ReviewPanel --> ECharts
```

### 2.1 数据流说明

1. **数据采集**：原始 CSV 数据或 StreamProducer 模拟事件流
2. **流式处理**：背压管理器调控生产/消费速率，消费者并发处理
3. **特征工程**：TF-IDF 字符级向量化 + LLM API 情感/类目/摘要提取
4. **轻量存储**：Parquet 分区存储、DuckDB SQL 查询、CSV 导出
5. **数据 API**：FastAPI 提供 6 个 RESTful 端点
6. **前端可视化**：ECharts 图表 + 刷选联动 + 评论检索

---

## 3. 快速开始与部署指南 (Quick Start)

### 3.1 环境要求

- Python 3.10+
- Windows / macOS / Linux

### 3.2 克隆项目

```bash
git clone <your-repo-url>
cd bigdata
```

### 3.3 创建虚拟环境

```bash
python -m venv .venv
.venv\Scripts\activate    # Windows
# source .venv/bin/activate  # Linux/macOS
```

### 3.4 安装依赖

```bash
pip install -r requirements.txt
```

### 3.5 一键启动看板

```bash
python run_app.py
```

启动脚本会自动：
1. 检测必要文件与端口占用
2. 启动 FastAPI 服务（uvicorn）
3. 轮询等待服务就绪
4. 自动打开浏览器访问 http://localhost:8000

按 `Ctrl+C` 可优雅终止服务。

### 3.6 启动流式模拟器（可选）

如需同时运行流数据模拟器：

```bash
cd week_8
python r1.py --qps 100 --queue_limit 500 --duration 60
```

---

## 4. 配置说明 (Configurations)

### 4.1 大模型 API Key 配置

本项目支持 MiniMax LLM 特征提取。配置步骤：

1. 在项目根目录创建 `.env` 文件：

```bash
MINIMAX_API_KEY=your_api_key_here
```

2. 或设置环境变量：

```bash
# Windows
set MINIMAX_API_KEY=your_api_key_here

# Linux/macOS
export MINIMAX_API_KEY=your_api_key_here
```

3. 如未配置 API Key，系统将自动降级为规则库计算，控制台会输出警告日志，但看板主体功能仍可正常使用。

### 4.2 监听端口配置

默认端口为 `8000`。如需修改，编辑 `run_app.py` 中的 `PORT` 变量：

```python
PORT = 9000  # 修改为所需端口
```

### 4.3 数据文件路径

| 变量 | 默认路径 | 说明 |
|------|----------|------|
| `FEATURES_PATH` | `week_10/batch_1000_features.csv` | LLM 增强数据 |
| `RAW_PATH` | `week_9/data/online_shopping_10_cats.csv` | 原始评论数据 |

---

## 5. 项目目录树说明 (Directory Tree)

```
bigdata/
├── .claude/               # Claude Code 项目配置
├── dashboard/             # 可视化看板
│   ├── server.py         # FastAPI 后端服务
│   └── frontend/
│       └── index.html    # ECharts 前端页面
├── week_1/               # 数据清洗入门（Polars 基础操作）
├── week_2/               # 数据分区存储（Parquet）
├── week_3/               # 进阶数据处理
├── week_4/               # M1 离线批处理管道（ETL）
│   ├── M1DataPipeline.py # 核心 ETL 管道（700 行）
│   └── run_m1_pipeline.py
├── week_5/               # 数据流架构设计（Lambda/Kappa）
├── week_6/               # 背压机制实践
│   ├── r1.py            # BackpressureManager 实现
│   └── r2.py            # 性能对比实验
├── week_7/               # 机器学习模型训练
│   └── r1.py            # 随机森林分类器
├── week_8/               # M2 实时流处理管道
│   ├── r1.py            # 工业级 Pipeline（含死信队列）
│   └── r2.py            # 混沌容错测试
├── week_9/               # LLM 特征提取
│   ├── r2.py            # 异步并发处理
│   └── data/            # 电商评论数据集
├── week_10/              # TF-IDF 特征提取
├── week_11/              # 异构特征融合与模型训练
│   └── r2.py            # 消融实验对比
├── run_app.py            # 一键启动脚本
├── requirements.txt      # 核心依赖清单
└── README.md             # 项目文档
```

---

## 6. 技术栈汇总

| 层级 | 技术 | 用途 |
|------|------|------|
| 数据处理 | Polars, Pandas, DuckDB, NumPy, SciPy | 批处理与 SQL 查询 |
| 流处理 | Python threading, queue | 并发流式处理 |
| 机器学习 | scikit-learn, LightGBM, SHAP | 分类器与模型解释 |
| LLM | OpenAI SDK (MiniMax API) | 特征提取与文本分析 |
| Web 服务 | FastAPI, uvicorn | RESTful API |
| 前端 | ECharts 5 | 数据可视化 |
| 容错 | Tenacity, signal handler | 重试机制与优雅退出 |

---

## 7. 许可说明

本项目仅供学习与课程实验使用。