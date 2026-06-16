import pandas as pd
import matplotlib.pyplot as plt
import os

def plot_task3_figure3():
    """
    专门绘制任务3 图3：
    - 左侧：4组扰动模式的 queue_depth 随时间变化曲线
    - 右侧：4组队列深度的分布直方图
    数据文件严格使用 1.csv ~ 4.csv（位于 D:\VScode python\bigdata\week_6\）
    """
    plt.rcParams['font.sans-serif'] = ['SimHei']   # 支持中文显示
    plt.rcParams['axes.unicode_minus'] = False
    
    fig, axes = plt.subplots(1, 2, figsize=(18, 8), gridspec_kw={'width_ratios': [3, 2]})
    
    # 4个CSV文件路径（严格按1.csv - 4.csv）
    csv_files = [
        r"D:\VScode python\bigdata\week_6\1.csv",   # 无扰动
        r"D:\VScode python\bigdata\week_6\2.csv",   # 均匀抖动
        r"D:\VScode python\bigdata\week_6\3.csv",   # 温和突发
        r"D:\VScode python\bigdata\week_6\4.csv"    # 激烈突发
    ]
    
    # 对应实验组名称（完全按照任务3要求）
    labels = [
        "无扰动 (Stable)",
        "均匀抖动 (Jitter factor=0.9)",
        "温和突发 (2x, 1s)",
        "激烈突发 (4x, 1.5s)"
    ]
    colors = ['blue', 'orange', 'green', 'red']
    
    all_depths = []  # 用于右侧直方图
    
    # ==================== 左侧：4条时间序列曲线 ====================
    for file_path, label, color in zip(csv_files, labels, colors):
        if os.path.exists(file_path):
            try:
                df = pd.read_csv(file_path)
                df = df.sort_values(by='elapsed_sec')
                
                axes[0].plot(
                    df['elapsed_sec'], 
                    df['queue_depth'], 
                    label=label,
                    color=color,
                    linewidth=2.5,
                    alpha=0.85
                )
                all_depths.append(df['queue_depth'].values)
                print(f"✅ 已加载 {label} 数据（{len(df)} 条记录）")
            except Exception as e:
                print(f"⚠️ 读取 {label} 文件出错: {e}")
        else:
            print(f"❌ 文件不存在: {file_path}")
    
    axes[0].set_title('图 3-左：不同扰动模式下队列深度随时间变化曲线\n'
                      '(基线参数 λ=4/s, t=0.2s, n=1)', 
                      fontsize=16, fontweight='bold')
    axes[0].set_xlabel('Elapsed Time (seconds)', fontsize=13)
    axes[0].set_ylabel('Queue Depth', fontsize=13)
    axes[0].grid(True, linestyle='--', alpha=0.7)
    axes[0].legend(fontsize=12, loc='upper left')
    
    # ==================== 右侧：4组分布直方图 ====================
    for depths, label, color in zip(all_depths, labels, colors):
        axes[1].hist(
            depths, 
            bins=30, 
            alpha=0.65, 
            label=label, 
            color=color, 
            edgecolor='black', 
            linewidth=0.8
        )
    
    axes[1].set_title('图 3-右：队列深度分布直方图', fontsize=16, fontweight='bold')
    axes[1].set_xlabel('Queue Depth', fontsize=13)
    axes[1].set_ylabel('Frequency', fontsize=13)
    axes[1].grid(True, linestyle='--', alpha=0.7)
    axes[1].legend(fontsize=11)
    
    # 总标题
    plt.suptitle('图 3：突发脉冲 vs 均匀抖动（任务3）\n'
                 '左侧时间序列曲线 + 右侧分布直方图', 
                 fontsize=20, fontweight='bold')
    
    plt.tight_layout(rect=[0, 0, 1, 0.96])
    
    # 保存高清图片（直接插入报告）
    save_path = r"D:\VScode python\bigdata\week_6\图3_任务3_突发脉冲vs均匀抖动.png"
    plt.savefig(save_path, dpi=300, bbox_inches='tight')
    print(f"\n🎉 图 3 已生成并保存至：\n{save_path}")
    
    plt.show()


if __name__ == "__main__":
    print("🚀 正在生成任务3 图3（4组扰动对比）...")
    plot_task3_figure3()
    print("全部完成！可直接把保存的PNG插入实验报告。")