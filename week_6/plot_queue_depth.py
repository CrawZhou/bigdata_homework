import pandas as pd
import matplotlib.pyplot as plt
import numpy as np
import glob
import os

def plot_queue_depth_comparison():
    """
    读取多组实验数据，绘制队列深度随时间变化的对比图
    """
    # 获取所有实验数据文件
    csv_files = []
    for i in range(6):  # experiment_metrics.csv 到 experiment_metrics5.csv
        if i == 0:
            filename = "experiment_metrics.csv"
        else:
            filename = f"experiment_metrics{i}.csv"
        
        filepath = os.path.join("D:\\VScode python\\bigdata\\week_6", filename)
        if os.path.exists(filepath):
            csv_files.append(filepath)
    
    # 设置绘图样式
    plt.figure(figsize=(14, 8))
    colors = ['blue', 'red', 'green', 'orange', 'purple', 'brown']
    
    # 定义每组实验的参数组合说明
    # 这里需要根据实际实验参数进行调整
    experiment_params = [
        "(λ=100, t=0.02, n=2)",  # 实验组1
        "(λ=150, t=0.02, n=2)",  # 实验组2
        "(λ=100, t=0.05, n=2)",  # 实验组3
        "(λ=100, t=0.02, n=3)",  # 实验组4
        "(λ=200, t=0.02, n=2)",  # 实验组5
        "(λ=100, t=0.02, n=1)"   # 实验组6
    ]
    
    for idx, file_path in enumerate(csv_files):
        # 读取CSV数据
        try:
            df = pd.read_csv(file_path)
            # 确保数据按时间排序
            df = df.sort_values(by='elapsed_sec')
            
            # 绘制队列深度随时间的变化
            plt.plot(
                df['elapsed_sec'], 
                df['queue_depth'], 
                label=f'Exp {idx+1} {experiment_params[idx]}',
                color=colors[idx % len(colors)],
                alpha=0.7,
                linewidth=1.2
            )
        except FileNotFoundError:
            print(f"文件不存在: {file_path}")
            continue
        except Exception as e:
            print(f"读取文件 {file_path} 时出错: {str(e)}")
            continue
    
    # 设置图表标题和轴标签
    plt.title('Queue Depth Comparison Across Different Experimental Groups', fontsize=16, fontweight='bold')
    plt.xlabel('Elapsed Time (seconds)', fontsize=12)
    plt.ylabel('Queue Depth', fontsize=12)
    
    # 显示网格
    plt.grid(True, linestyle='--', alpha=0.6)
    
    # 添加图例
    plt.legend(loc='upper right', fontsize=10)
    
    # 调整布局
    plt.tight_layout()
    
    # 显示图表
    plt.show()
    
    print(f"总共处理了 {len(csv_files)} 个实验数据文件")


def plot_queue_depth_with_avg_trend():
    """
    绘制队列深度并添加平均趋势线
    """
    csv_files = []
    for i in range(6):  # experiment_metrics.csv 到 experiment_metrics5.csv
        if i == 0:
            filename = "experiment_metrics.csv"
        else:
            filename = f"experiment_metrics{i}.csv"
        
        filepath = os.path.join("D:\\VScode python\\bigdata\\week_6", filename)
        if os.path.exists(filepath):
            csv_files.append(filepath)
    
    plt.figure(figsize=(16, 10))
    colors = ['blue', 'red', 'green', 'orange', 'purple', 'brown']
    avg_colors = ['lightblue', 'lightcoral', 'lightgreen', 'navajowhite', 'plum', 'rosybrown']
    
    # 定义每组实验的参数组合说明
    experiment_params = [
        "(λ=100, t=0.02, n=2)",  # 实验组1
        "(λ=150, t=0.02, n=2)",  # 实验组2
        "(λ=100, t=0.05, n=2)",  # 实验组3
        "(λ=100, t=0.02, n=3)",  # 实验组4
        "(λ=200, t=0.02, n=2)",  # 实验组5
        "(λ=100, t=0.02, n=1)"   # 实验组6
    ]
    
    for idx, file_path in enumerate(csv_files):
        try:
            df = pd.read_csv(file_path)
            df = df.sort_values(by='elapsed_sec')
            
            # 绘制原始队列深度数据
            plt.plot(
                df['elapsed_sec'], 
                df['queue_depth'], 
                label=f'Exp {idx+1} {experiment_params[idx]}',
                color=colors[idx % len(colors)],
                alpha=0.4,
                linewidth=0.8
            )
            
            # 计算并绘制移动平均趋势线
            window_size = max(10, len(df)//20)  # 动态调整窗口大小
            df_smooth = df.copy()
            df_smooth['queue_depth_smooth'] = df['queue_depth'].rolling(window=window_size, center=True).mean()
            
            plt.plot(
                df_smooth['elapsed_sec'],
                df_smooth['queue_depth_smooth'],
                color=colors[idx % len(colors)],
                linewidth=2.0,
                label=f'Smoothed Exp {idx+1}'
            )
        except FileNotFoundError:
            print(f"文件不存在: {file_path}")
            continue
        except Exception as e:
            print(f"读取文件 {file_path} 时出错: {str(e)}")
            continue
    
    plt.title('Queue Depth Comparison with Smoothed Trends', fontsize=16, fontweight='bold')
    plt.xlabel('Elapsed Time (seconds)', fontsize=12)
    plt.ylabel('Queue Depth', fontsize=12)
    plt.grid(True, linestyle='--', alpha=0.6)
    plt.legend(loc='upper right', fontsize=9)
    plt.tight_layout()
    plt.show()


if __name__ == "__main__":
    print("正在绘制队列深度对比图...")
    
    # 绘制基本对比图
    plot_queue_depth_comparison()
    
    # 绘制带有平滑趋势的对比图
    plot_queue_depth_with_avg_trend()
    
    print("绘图完成！")