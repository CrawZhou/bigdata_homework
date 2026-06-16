"""
任务5：闭环数据管道与特征落盘持久化
将LLM提取的特征与原始数据拼接，并保存为CSV文件
"""

import os
import json
import re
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
    """使用LLM从评论文本中提取结构化特征"""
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


def load_sample_data():
    """加载样本数据"""
    csv_path = r"D:\VScode python\bigdata\week_9\data\online_shopping_10_cats.csv"

    if os.path.exists(csv_path):
        df = pd.read_csv(csv_path)
        # 使用iloc[100:105]截取5条测试数据
        return df.iloc[100:105].copy()

    # 如果文件不存在，使用内置示例数据
    print("警告: 未找到数据文件，使用内置示例数据进行测试")
    data = {
        'cat': ['书籍', '平板', '手机', '服装', '家电'],
        'label': [1, 0, 1, 0, 1],
        'review': [
            "东西质量不错，物流也很快，就是价格有点贵，整体满意",
            "收到货后发现有损坏，联系客服态度很差，很失望",
            "还行吧，没什么特别的，中规中矩的一次购物体验",
            "包装太简陋了，收到时产品都变形了，希望商家改进",
            "性价比很高的一款产品，已经第三次购买了，推荐购买"
        ]
    }
    return pd.DataFrame(data)


if __name__ == "__main__":
    print("=" * 60)
    print("任务5：特征拼接与数据落盘")
    print("=" * 60)

    # 1. 加载原始数据
    df_original = load_sample_data()
    print(f"\n原始数据: {len(df_original)} 条")
    print("原始列:", df_original.columns.tolist())

    # 2. 批量提取特征
    print("\n正在提取特征...")
    features_list = []
    for i, review in enumerate(df_original['review']):
        print(f"  处理第 {i+1}/{len(df_original)} 条...", end=" ")
        features = extract_features(review)
        features_list.append(features)
        print(f"完成")

    # 3. 构建特征DataFrame
    df_features = pd.DataFrame(features_list)
    print("\n提取的特征:")
    print(df_features)

    # 4. 水平拼接 - 原表 + 新特征列
    df_augmented = pd.concat([df_original, df_features], axis=1)
    print("\n" + "=" * 60)
    print("拼接后的完整数据表 (宽表):")
    print("=" * 60)
    print(df_augmented.to_string())

    # 5. 持久化落盘
    output_path = r"D:\VScode python\bigdata\week_9\augmented_reviews_sample.csv"
    df_augmented.to_csv(output_path, index=False, encoding='utf-8-sig')
    print(f"\n数据已保存至: {output_path}")

    # 6. 数据质量校验
    print("\n" + "=" * 60)
    print("数据质量校验:")
    print("=" * 60)
    df_check = pd.read_csv(output_path)
    print(f"  行数: {len(df_check)}")
    print(f"  列数: {len(df_check.columns)}")
    print(f"  列名: {df_check.columns.tolist()}")
    print(f"\n文件内容预览:")
    print(df_check.to_string())

    print("\n" + "=" * 60)
    print("任务5完成！")
    print("=" * 60)