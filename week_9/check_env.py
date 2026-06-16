
import os
import sys
from dotenv import load_dotenv

# 加载.env文件
load_dotenv()

def check_environment():
    """检查并显示环境配置状态"""
    # 检查API密钥
    api_key = os.getenv("MINIMAX_API_KEY")
    if api_key:
        # 显示密钥的前几位和后几位，中间用***代替
        if len(api_key) > 10:
            masked_key = api_key[:4] + "***" + api_key[-4:]
        else:
            masked_key = "***"
        print(f"\n[OK] MINIMAX_API_KEY已配置")
        print(f"     值: {masked_key}")
    else:
        print(f"\n[警告] MINIMAX_API_KEY 未配置")
        print(f"       请设置环境变量或复制 .env.example 为 .env 后填入密钥")

if __name__ == "__main__":
    check_environment()