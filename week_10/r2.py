

import os
import json
import asyncio
import re
from dotenv import load_dotenv
from openai import AsyncOpenAI
from tqdm import tqdm

load_dotenv()

client = AsyncOpenAI(
    api_key=os.getenv("MINIMAX_API_KEY"),
    base_url="https://api.minimax.chat/v1"
)

# 定义并发上限
MAX_CONCURRENCY = 20
sem = asyncio.Semaphore(MAX_CONCURRENCY)


async def extract_features(text: str) -> dict:
    """
    使用LLM从评论文本中提取结构化特征（带并发控制）
    使用 async with sem 将核心网络请求包裹，实现并发度控制
    """
    prompt = f"""你是专业并且资深的电商数据流清洗组件。你的任务是从用户评论中提取结构化特征。

输入评论：{text}

请严格按以下格式输出JSON对象（仅返回JSON，不要任何额外解释）：
{{
    "sentiment": "情感倾向，只能是正面/负面/中性之一",
    "category": "问题归属，只能是物流/质量/价格/服务/综合之一",
    "summary": "核心诉求概括，限制在15个汉字以内"
}}

请仅返回一个纯净的JSON对象，绝不要包含诸如"好的"、"这是你的JSON"等任何额外解释性文本。"""

    # 使用信号量控制并发：当并发达到20时，第21个任务会排队等待
    async with sem:
        response = await client.chat.completions.create(
            model="MiniMax-M2.7",
            messages=[
                {"role": "user", "content": prompt}
            ],
            extra_body={"reasoning_split": True}
        )

    result_text = response.choices[0].message.content

    try:
        result = json.loads(result_text)
        return result
    except (json.JSONDecodeError, TypeError):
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


async def main():

    test_reviews = [
        "充电器在国内，包装很好，物流很快，但是质量一般，用了三天就坏了，性价比不高。",
        "这本书写的非常棒！作者用通俗易懂的语言讲解了复杂的概念，强烈推荐！",
        "衣服尺码偏小，建议拍大一号。颜色和图片差不多，面料也还可以。",
        "物流太慢了，等了两周才到，而且包装盒都压坏了。",
        "性价比很高，比实体店便宜不少，会再次购买。"
    ]

    print(f"使用 Semaphore ({MAX_CONCURRENCY}) 控制并发")

    tasks = [extract_features(text) for text in test_reviews]
    results = await asyncio.gather(*tasks)

    for text, result in zip(test_reviews, results):
        print(f"\n输入: {text[:30]}...")
        print(f"  sentiment: {result['sentiment']}")
        print(f"  category: {result['category']}")
        print(f"  summary: {result['summary']}")


    print(f"验证成功！最大并发数: {MAX_CONCURRENCY}")


if __name__ == "__main__":
    asyncio.run(main())
