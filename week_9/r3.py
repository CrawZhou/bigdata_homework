"""
任务4：小批量串行处理与DataFrame重构
批量提取特征并转换为DataFrame
"""

import os
import json
import re
import time
import pandas as pd
from dotenv import load_dotenv

# 加载.env文件
load_dotenv()

from openai import OpenAI

# 初始化客户端
client = OpenAI(
    api_key=os.getenv("MINIMAX_API_KEY"),
    base_url="https://api.minimax.chat/v1"
)


def extract_features(text: str) -> dict:
    """
    使用LLM从评论文本中提取结构化特征
    包含防御性编程，处理JSON解析失败的情况
    """
    prompt = f"""你是专业的电商数据流清洗组件。你的任务是从用户评论中提取结构化特征。

输入评论：{text}

请严格按以下格式输出JSON对象（仅返回JSON，不要任何额外解释）：
{{
    "sentiment": "情感倾向，只能是正面/负面/中性之一",
    "category": "问题归属，只能是物流/质量/价格/服务/综合之一",
    "summary": "核心诉求概括，限制在15个汉字以内"
}}

请仅返回一个纯净的JSON对象，绝不要包含诸如"好的"、"这是你的JSON"等任何额外解释性文本。"""

    try:
        response = client.chat.completions.create(
            model="MiniMax-M2.7",
            messages=[{"role": "user", "content": prompt}],
            extra_body={"reasoning_split": True}
        )
        result_text = response.choices[0].message.content
        try:
            result = json.loads(result_text)
            return result
        except (json.JSONDecodeError, TypeError):
            import re
            match = re.search(r'\{.*\}', result_text, re.DOTALL)
            if match:
                try:
                    return json.loads(match.group())
                except:
                    pass
            return {"sentiment": "解析失败", "category": "解析失败", "summary": "解析失败"}
    except Exception as e:
        return {"sentiment": "错误", "category": "错误", "summary": str(e)}


def load_test_data():
    """
    加载测试数据
    如果找不到online_shopping_10_cats.csv，使用内置示例数据
    """
    csv_path = os.path.join(os.path.dirname(__file__), "data", "online_shopping_10_cats.csv")

    # 备选路径
    if not os.path.exists(csv_path):
        csv_path = r"D:\VScode python\bigdata\week_9\data\online_shopping_10_cats.csv"

    if os.path.exists(csv_path):
        df = pd.read_csv(csv_path)
        # 使用iloc[100:105]截取5条测试数据
        return df['review'].iloc[100:105].tolist()

    # 如果文件不存在，使用示例评论数据
    print("警告: 未找到online_shopping_10_cats.csv，使用内置示例数据进行测试")
    sample_reviews = [
        "东西质量不错，物流也很快，就是价格有点贵，整体满意",
        "收到货后发现有损坏，联系客服态度很差，很失望",
        "还行吧，没什么特别的，中规中矩的一次购物体验",
        "包装太简陋了，收到时产品都变形了，希望商家改进",
        "性价比很高的一款产品，已经第三次购买了，推荐购买"
    ]
    return sample_reviews


if __name__ == "__main__":
    print("=" * 60)
    print("任务4：批量特征提取测试")
    print("=" * 60)

    # 加载测试数据
    reviews = load_test_data()
    print(f"\n加载了 {len(reviews)} 条评论进行测试:\n")

    for i, review in enumerate(reviews):
        print(f"[{i+1}] {review[:50]}..." if len(review) > 50 else f"[{i+1}] {review}")
    print()

    # 开始计时
    start_time = time.perf_counter()

    # 批量处理
    results = []
    for i, review in enumerate(reviews):
        print(f"正在处理第 {i+1}/{len(reviews)} 条评论...", end=" ")
        result = extract_features(review)
        results.append(result)
        print(f"完成 | sentiment={result['sentiment']}, category={result['category']}")

    # 结束计时
    end_time = time.perf_counter()
    total_time = end_time - start_time

    # 转换为DataFrame
    df_results = pd.DataFrame(results)

    print("\n" + "=" * 60)
    print("处理结果 DataFrame:")
    print("=" * 60)
    print(df_results.to_string())

    print("\n" + "=" * 60)
    print("性能统计:")
    print("=" * 60)
    print(f"处理数量: {len(reviews)} 条")
    print(f"总耗时: {total_time:.2f} 秒")
    print(f"平均耗时: {total_time/len(reviews):.2f} 秒/条")