
import os
import json
import asyncio
import re
import time
import pandas as pd
from dotenv import load_dotenv
from openai import AsyncOpenAI
from tenacity import retry, stop_after_attempt, wait_exponential, retry_if_exception_type
from openai import RateLimitError, APIError
from tqdm.auto import tqdm


load_dotenv()

client = AsyncOpenAI(
    api_key=os.getenv("MINIMAX_API_KEY"),
    base_url="https://api.minimax.chat/v1"
)

# 并发控制
MAX_CONCURRENCY = 20
sem = asyncio.Semaphore(MAX_CONCURRENCY)


@retry(
    stop=stop_after_attempt(10),
    wait=wait_exponential(multiplier=1, min=2, max=60),
    retry=retry_if_exception_type((RateLimitError, APIError)),
    reraise=True
)
async def extract_features(text: str) -> dict:
    """
    使用LLM从评论文本中提取结构化特征
    带指数退避重试机制和并发控制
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


async def process_batch(texts: list, progress_desc: str = "Processing") -> list:
    """
    批量处理文本，异步并发执行，带进度条
    """
    tasks = [extract_features(text) for text in texts]
    results = []

    # 使用 tqdm 配合 asyncio.as_completed 追踪进度
    pbar = tqdm(total=len(tasks), desc=progress_desc)

    for coro in asyncio.as_completed(tasks):
        result = await coro
        results.append(result)
        pbar.update(1)

    pbar.close()
    return results


async def main():
    print("=" * 60)
    print("任务4: 1000条数据高速清洗与结果落盘")
    print(f"并发控制: Semaphore({MAX_CONCURRENCY})")
    print("=" * 60)

    # 1. 读取数据
    data_path = os.path.join(os.path.dirname(__file__), '..', 'week_9', 'data', 'online_shopping_10_cats.csv')
    df_source = pd.read_csv(data_path)

    # 截取1000条评论记录
    test_count = 1000
    df_test = df_source.sample(n=test_count, random_state=42).copy()

    print(f"\n--- 数据加载 ---")
    print(f"总数据量: {len(df_source)} 条")
    print(f"测试集大小: {len(df_test)} 条")
    print(f"数据列: {list(df_test.columns)}")

    test_texts = df_test['review'].tolist()

    # 2. 异步任务编排：使用列表推导式生成1000个任务协程
    print(f"\n--- 异步特征提取 ---")
    print(f"并发数: {MAX_CONCURRENCY}, 任务数: {len(test_texts)}")

    # 记录开始时间
    start_time = time.time()

    # 3. 聚合与进度监控
    results = await process_batch(test_texts, f"提取特征 (并发{MAX_CONCURRENCY})")

    # 记录结束时间
    end_time = time.time()
    actual_time_seconds = end_time - start_time
    actual_time_minutes = actual_time_seconds / 60

    # 理论计算：单线程8秒/条
    single_thread_seconds = 8 * len(test_texts)
    single_thread_minutes = single_thread_seconds / 60
    speedup_ratio = single_thread_seconds / actual_time_seconds

    print(f"\n--- 时耗对比 ---")
    print(f"理论耗时（单线程 8秒/条 × {len(test_texts)}条）: {single_thread_minutes:.2f} 分钟")
    print(f"实际耗时（并发{MAX_CONCURRENCY}）: {actual_time_minutes:.2f} 分钟")
    print(f"加速倍数: {speedup_ratio:.1f} 倍")

    # 4. 结果拼接与持久化
    print(f"\n--- 结果落盘 ---")

    # 将结果列表转换为DataFrame
    df_features = pd.DataFrame(results)

    # 与原表切片水平拼接
    df_combined = pd.concat([df_test.reset_index(drop=True), df_features], axis=1)

    # 保存为 CSV
    output_path = os.path.join(os.path.dirname(__file__), 'batch_1000_features.csv')
    df_combined.to_csv(output_path, index=False, encoding='utf-8')

    print(f"结果已保存: {output_path}")
    print(f"保存记录数: {len(df_combined)}")

    # 打印统计信息
    print(f"\n--- 特征统计 ---")
    print(f"情感分布:\n{df_features['sentiment'].value_counts()}")
    print(f"\n类别分布:\n{df_features['category'].value_counts()}")

    # 显示前5条结果
    print(f"\n--- 前5条结果预览 ---")
    for idx, row in df_combined.head(5).iterrows():
        print(f"{idx+1}. [{row['cat']}] {row['sentiment']}/{row['category']}: {row['summary']}")

    print("\n" + "=" * 60)
    print("1000条数据处理闭环完成！")
    print("=" * 60)


if __name__ == "__main__":
    asyncio.run(main())
