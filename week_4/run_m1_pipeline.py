import polars as pl
import sys
import os

# 将当前目录添加到sys.path，以便可以导入同目录下的模块
sys.path.append(os.path.dirname(os.path.abspath(__file__)))

from M1DataPipeline import M1DataPipeline

def run_m1_pipeline():
    """运行M1数据管道"""
    print("🚀 开始运行 M1DataPipeline...")
    
    try:
        # 创建管道实例
        pipeline = M1DataPipeline()
        
        # 运行整个管道流程
        pipeline.run_pipeline()
        
        print("✅ M1DataPipeline 运行完成！")
    except Exception as e:
        print(f"❌ M1DataPipeline 运行失败: {str(e)}")
        raise

if __name__ == "__main__":
    run_m1_pipeline()
