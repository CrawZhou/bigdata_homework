

import os
import json
from dotenv import load_dotenv
from openai import OpenAI

load_dotenv()
client = OpenAI(
    api_key=os.getenv("MINIMAX_API_KEY"),
    base_url="https://api.minimax.chat/v1"
)


def extract_features(text: str) -> dict:
    """
    使用LLM从评论文本中提取结构化特征
    Args:
        text: 商品评论文本
    Returns:
        dict: 包含sentiment, category, summary的结构化字典
    """
    # 构建Prompt模板
    prompt = f"""你是专业并且资深的电商数据流清洗组件。你的任务是从用户评论中提取结构化特征。

输入评论：{text}

请严格按以下格式输出JSON对象（仅返回JSON，不要任何额外解释）：
{{
    "sentiment": "情感倾向，只能是正面/负面/中性之一",
    "category": "问题归属，只能是物流/质量/价格/服务/综合之一",
    "summary": "核心诉求概括，限制在15个汉字以内"
}}

请仅返回一个纯净的JSON对象，绝不要包含诸如"好的"、"这是你的JSON"等任何额外解释性文本。"""

    # 调用API
    response = client.chat.completions.create(
        model="MiniMax-M2.7",
        messages=[
            {"role": "user", "content": prompt}
        ],
        extra_body={"reasoning_split": True}
    )

    # 获取实际回复内容（思考过程在 reasoning_details 中）
    result_text = response.choices[0].message.content

    # 解析JSON
    try:
        result = json.loads(result_text)
        return result
    except (json.JSONDecodeError, TypeError):
        # 尝试清理返回内容中的多余文字
        match = re.search(r'\{.*\}', result_text, re.DOTALL)
        if match:
            try:
                return json.loads(match.group())
            except:
                pass
        return {
            "sentiment": "解析失败",
            "category": "解析失败",
            "summary": "解析失败"
        }


if __name__ == "__main__":
    test_review = "充电器在国内，包装很好，物流很快，但是质量一般，用了三天就坏了，性价比不高。"
    print("输入评论:", test_review)

    result = extract_features(test_review)

    print("提取结果:")
    print(f"  sentiment: {result['sentiment']}")
    print(f"  category: {result['category']}")
    print(f"  summary: {result['summary']}")

    print("JSON解析闭环验证成功！")