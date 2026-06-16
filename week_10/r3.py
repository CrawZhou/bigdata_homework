
import os
import json
import asyncio
import re
from dotenv import load_dotenv
from openai import AsyncOpenAI
from tenacity import retry, stop_after_attempt, wait_exponential, retry_if_exception_type
from openai import RateLimitError, APIError

load_dotenv()

client = AsyncOpenAI(
    api_key=os.getenv("MINIMAX_API_KEY"),
    base_url="https://api.minimax.chat/v1"
)

# 并发控制信号量
sem = asyncio.Semaphore(20)


@retry(
    stop=stop_after_attempt(10),  # 最大重试10次
    wait=wait_exponential(multiplier=1, min=2, max=60),  # 指数退避：初始2秒，最大60秒
    retry=retry_if_exception_type((RateLimitError, APIError)),  # 仅在API错误时重试
    reraise=True  # 重试耗尽后仍抛出异常
)
async def extract_features(text: str) -> dict:
    """
    使用LLM提取特征（带指数退避重试机制）
    当遇到429限流或502错误时，自动等待后重试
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


    test_review = "充电器在国内，包装很好，物流很快，但是质量一般，用了三天就坏了，性价比不高。"

    print(f"\n输入: {test_review}")

    try:
        result = await extract_features(test_review)
        print(f"\n提取结果:")
        print(f"  sentiment: {result['sentiment']}")
        print(f"  category: {result['category']}")
        print(f"  summary: {result['summary']}")
        print("\n重试机制验证成功！")
    except Exception as e:
        print(f"\n重试耗尽后失败: {type(e).__name__}: {e}")

    print("验证方法：将 Semaphore 并发数调高至 100")


if __name__ == "__main__":
    asyncio.run(main())
