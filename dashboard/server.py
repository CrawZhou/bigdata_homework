from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles
import pandas as pd
import os
import logging
from dotenv import load_dotenv

# ============ 日志配置 ============
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S"
)
log = logging.getLogger(__name__)

# ============ 颜色输出 ============
class Colors:
    RED = "\033[91m"
    YELLOW = "\033[93m"
    GREEN = "\033[92m"
    RESET = "\033[0m"

def print_warning(msg):
    log.warning(f"{Colors.YELLOW}{msg}{Colors.RESET}")

def print_success(msg):
    log.info(f"{Colors.GREEN}{msg}{Colors.RESET}")

# ============ 全局状态（降级标志）============
system_status = {
    "llm_active": False,
    "llm_reason": None,
    "data_loaded": False,
    "data_source": None,
    "data_count": 0
}

# ============ 环境检测 ============
load_dotenv()
api_key = os.getenv("MINIMAX_API_KEY") or os.getenv("SILICONFLOW_API_KEY") or os.getenv("DASHSCOPE_API_KEY")
if api_key:
    system_status["llm_active"] = True
    print_success("LLM API Key 检测正常，LLM 特征功能已启用")
else:
    system_status["llm_active"] = False
    system_status["llm_reason"] = "API_KEY_MISSING"
    print_warning("=" * 50)
    print_warning("  警告：未检测到大模型 API Key（MINIMAX_API_KEY / SILICONFLOW_API_KEY / DASHSCOPE_API_KEY）")
    print_warning("  系统将降级为内置规则库计算，部分功能受限")
    print_warning("  如需启用完整 LLM 功能，请配置 .env 文件")
    print_warning("=" * 50)

# ============ 数据加载（带 fallback）============
FEATURES_PATH = r"D:\VScode python\bigdata\week_10\batch_1000_features.csv"
RAW_PATH = r"D:\VScode python\bigdata\week_9\data\online_shopping_10_cats.csv"

def load_data():
    """加载数据，带完整的路径检测与友好降级"""
    # 优先加载 LLM 增强数据
    if os.path.exists(FEATURES_PATH):
        df = pd.read_csv(FEATURES_PATH)
        system_status["data_source"] = "llm_enhanced"
        system_status["data_count"] = len(df)
        system_status["data_loaded"] = True
        print_success(f"已加载 LLM 增强数据: {len(df)} 条")
        return df

    # 回退到原始数据
    if os.path.exists(RAW_PATH):
        df = pd.read_csv(RAW_PATH)
        # 如果原始数据没有 sentiment 列，根据 label 生成
        if "sentiment" not in df.columns and "label" in df.columns:
            df["sentiment"] = df["label"].map({1: "正面", 0: "负面"})
        system_status["data_source"] = "raw_fallback"
        system_status["data_count"] = len(df)
        system_status["data_loaded"] = True
        print_warning(f"已加载原始数据（回退模式）: {len(df)} 条")
        if not system_status["llm_active"]:
            print_warning("提示：LLM 特征文件不存在，可运行 week_9/r3.py 生成增强数据")
        return df

    # 两个文件都不存在 - 友好崩溃
    system_status["data_loaded"] = False
    system_status["data_source"] = "none"
    log.error(f"数据文件缺失：")
    log.error(f"  - {FEATURES_PATH}")
    log.error(f"  - {RAW_PATH}")
    log.error("请确保至少存在上述一个数据文件，或检查路径配置")
    raise FileNotFoundError(
        f"核心数据文件缺失，系统无法启动。\n"
        f"请检查以下路径是否存在：\n"
        f"  1. {FEATURES_PATH}\n"
        f"  2. {RAW_PATH}"
    )

try:
    df = load_data()
except FileNotFoundError as e:
    log.error(str(e))
    raise SystemExit(1) from e

app = FastAPI(title="大数据分析看板 API")

# CORS 中间件
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

@app.get("/api/health")
def health_check():
    return {"status": "ok", "message": "服务运行正常"}

@app.get("/api/system-status")
def get_system_status():
    """返回系统运行状态，供前端检测降级标记"""
    return system_status

@app.get("/api/category-distribution")
def get_category_distribution():
    """返回各品类的样本数量，供前端饼图/柱状图使用"""
    stats = df["cat"].value_counts()
    return {
        "categories": stats.index.tolist(),
        "counts": stats.values.tolist()
    }

@app.get("/api/sentiment-overview")
def get_sentiment_overview(cat: str = None):
    """返回各品类的情感分布，供前端堆叠柱状图使用
    如果指定了 cat 参数，则只返回该品类的情感分布
    """
    filtered = df if cat is None else df[df["cat"] == cat]
    pivot = filtered.groupby(["cat", "sentiment"]).size().unstack(fill_value=0)
    result = []
    for cat_name in pivot.index:
        result.append({
            "category": cat_name,
            **{col: int(pivot.loc[cat_name, col]) for col in pivot.columns}
        })
    return {"data": result}

@app.get("/api/reviews")
def get_reviews(cat: str = None, sentiment: str = None, query: str = None, indices: str = None, limit: int = 50):
    """按品类、情感、搜索关键词筛选评论列表，支持正则表达式搜索和索引过滤（刷选）"""
    filtered = df.copy()

    # 品类过滤
    if cat is not None:
        filtered = filtered[filtered["cat"] == cat]

    # 情感过滤
    if sentiment:
        filtered = filtered[filtered["sentiment"] == sentiment]

    # 正则搜索
    if query:
        try:
            filtered = filtered[filtered["review"].str.contains(query, case=False, na=False, regex=True)]
        except Exception as e:
            print(f"正则表达式错误: {e}，降级为普通字符串匹配")
            try:
                filtered = filtered[filtered["review"].str.contains(query, case=False, na=False, regex=False)]
            except Exception:
                filtered = filtered.iloc[0:0]

    # 索引过滤（刷选后的数据）
    if indices:
        try:
            index_list = [int(i) for i in indices.split(',')]
            filtered = filtered.iloc[index_list]
        except Exception:
            filtered = filtered.iloc[0:0]

    records = filtered.head(limit).to_dict(orient="records")
    return {"total": len(filtered), "data": records}

@app.get("/api/sentiment-scatter")
def get_sentiment_scatter(cat: str = None, sentiment: str = None):
    """返回用于刷选的散点图数据
    每个数据点包含：索引、品类、情感、评论长度（X轴）、意见词数量（Y轴）
    """
    filtered = df.copy()
    if cat is not None:
        filtered = filtered[filtered["cat"] == cat]
    if sentiment:
        filtered = filtered[filtered["sentiment"] == sentiment]

    # 重置索引以获取原始行号作为唯一标识
    filtered = filtered.reset_index(drop=True)

    result = []
    sentiment_map = {"正面": 2, "负面": 0, "中性": 1}

    for idx, row in filtered.iterrows():
        review_text = str(row.get("review", ""))
        result.append({
            "dataIndex": int(idx),
            "cat": row.get("cat", ""),
            "sentiment": row.get("sentiment", ""),
            "sentimentValue": sentiment_map.get(row.get("sentiment", ""), 1),
            "reviewLen": len(review_text),
            "opinionCount": len(review_text) // 15,  # 估算意见词数量
            "review": review_text[:50]
        })

    return {"data": result, "total": len(result)}

# 静态文件服务必须挂在所有 API 路由之后
app.mount("/", StaticFiles(directory="frontend", html=True), name="frontend")