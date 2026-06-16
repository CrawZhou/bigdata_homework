"""
任务6（拓展）：基座模型热切换与A/B测试
对比阿里云通义千问不同模型的特征提取效果
"""

import os
import json
import re
import time
import pandas as pd
from openai import OpenAI

# 阿里云通义千问 API 配置
# 注意：请将下面的 API_KEY 替换为你自己的阿里云 API Key
DASHSCOPE_API_KEY = "sk-1bfd4c04b7a8423bb419704875b15f35"

client = OpenAI(
    api_key=DASHSCOPE_API_KEY,
    base_url="https://dashscope.aliyuncs.com/compatible-mode/v1"
)

# 模型配置 - 通义千问小模型
MODELS = {
    "Qwen3-4B": "qwen3-4b",
}


def extract_features(text: str, model: str) -> dict:
    """
    使用指定模型从评论文本中提取结构化特征

    Args:
        text: 评论文本
        model: 模型标识符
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
            model=model,
            messages=[{"role": "user", "content": prompt}],
            response_format={"type": "json_object"},
            extra_body={"enable_thinking": False}
        )
        result_text = response.choices[0].message.content
        # 解析JSON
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
            return {"sentiment": "解析失败", "category": "解析失败", "summary": "解析失败"}
    except Exception as e:
        return {"sentiment": "错误", "category": "错误", "summary": str(e)}


def run_ab_test(reviews: list, model_name: str, model_id: str):
    """
    运行A/B测试

    Args:
        reviews: 评论列表
        model_name: 模型显示名称
        model_id: API模型ID
    """
    print(f"\n{'='*60}")
    print(f"模型: {model_name}")
    print(f"Model ID: {model_id}")
    print(f"{'='*60}")

    results = []
    start_time = time.perf_counter()

    for i, review in enumerate(reviews):
        print(f"  [{i+1}/{len(reviews)}] ", end="")
        result = extract_features(review, model_id)
        results.append(result)
        print(f"sentiment={result['sentiment']}, category={result['category']}")

    end_time = time.perf_counter()
    total_time = end_time - start_time

    # 统计解析失败数量
    failed_count = sum(1 for r in results if r['sentiment'] in ['解析失败', '错误'])

    print(f"\n  耗时统计: {total_time:.2f}秒 (平均 {total_time/len(reviews):.2f}秒/条)")
    print(f"  解析失败: {failed_count}/{len(reviews)}")

    return results, total_time, failed_count


def load_test_data():
    """加载测试数据"""
    csv_path = r"D:\VScode python\bigdata\week_9\data\online_shopping_10_cats.csv"

    if os.path.exists(csv_path):
        df = pd.read_csv(csv_path)
        return df['review'].iloc[100:105].tolist()

    # 内置示例数据
    return [
        "东西质量不错，物流也很快，就是价格有点贵，整体满意",
        "收到货后发现有损坏，联系客服态度很差，很失望",
        "还行吧，没什么特别的，中规中矩的一次购物体验",
        "包装太简陋了，收到时产品都变形了，希望商家改进",
        "性价比很高的一款产品，已经第三次购买了，推荐购买"
    ]


if __name__ == "__main__":
    # 检查 API Key
    if DASHSCOPE_API_KEY == "YOUR_API_KEY_HERE":
        print("错误: 请先在 r6.py 中设置你的阿里云 DASHSCOPE_API_KEY")
        print("提示: 访问 https://dashscope.console.aliyun.com/ 获取 API Key")
        exit(1)

    print("=" * 60)
    print("任务6：基座模型热切换与A/B测试（阿里云通义千问）")
    print("=" * 60)

    # 加载测试数据
    reviews = load_test_data()
    print(f"\n测试数据: {len(reviews)} 条评论\n")

    # 存储各模型测试结果
    all_results = {}

    # 遍历所有配置的模型进行测试
    for model_name, model_id in MODELS.items():
        print(f"\n{'#'*60}")
        print(f"## 测试 {model_name}")
        print(f"{'#'*60}")

        try:
            results, total_time, failed_count = run_ab_test(reviews, model_name, model_id)
            all_results[model_name] = {
                'results': results,
                'total_time': total_time,
                'failed_count': failed_count
            }
        except Exception as e:
            print(f"  错误: {str(e)}")
            print(f"  提示: 请检查 '{model_id}' 是否在平台可用模型列表中")
            all_results[model_name] = {
                'results': [],
                'total_time': 0,
                'failed_count': len(reviews),
                'error': str(e)
            }

    # 对比分析
    print("\n" + "=" * 60)
    print("A/B 测试对比结果")
    print("=" * 60)

    for model_name, data in all_results.items():
        print(f"\n【{model_name}】")
        if 'error' in data:
            print(f"  状态: 测试失败 - {data['error']}")
            continue
        print(f"  总耗时: {data['total_time']:.2f}秒")
        print(f"  平均耗时: {data['total_time']/len(reviews):.2f}秒/条")
        print(f"  解析失败: {data['failed_count']}/{len(reviews)}")

        if data['results']:
            df_model = pd.DataFrame(data['results'])
            print(f"  输出DataFrame:")
            print(df_model.to_string(index=False))

    print("\n" + "=" * 60)
    print("效果对比评估要点:")
    print("=" * 60)
    print("1. 格式服从度: 检查是否有解析失败的JSON输出")
    print("2. 特征对齐度: 对比不同模型提取的sentiment/category是否一致")
    print("3. 耗时对比: 大模型vs小模型的响应速度差异")
    print("4. 成本效益: 综合考虑准确率和响应速度的性价比")
    print("=" * 60)