
import os
from dotenv import load_dotenv

load_dotenv()

from openai import OpenAI
api_key = os.getenv("MINIMAX_API_KEY")

client = OpenAI(
    api_key=api_key,
    base_url="https://api.minimax.chat/v1"
)

# 发起测试请求
response = client.chat.completions.create(
    model="MiniMax-M2.7",
    messages=[
        {"role": "user", "content": "你好，请回复测试成功。"}
    ],
    extra_body={"reasoning_split": True}
)

# 打印响应内容
print("API连通性测试成功！")
print(f"模型: MiniMax-M2.7")
print(f"回复: {response.choices[0].message.content}")
print(f"完整响应对象: {response}")