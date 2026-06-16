"""
任务四：M2最终自检与打包递交

====================================================================
代码功能概述：
--------------------------------------------------------------------
本模块实现Milestone 2的最终自检与打包递交功能。执行流程包括：(1) 检查
所有交付文件是否存在并报告状态；(2) 将所有源文件、模型文件、文档及
运行时生成的日志/指标文件打包为ZIP压缩包；(3) 生成完整的交付物清单。
在打包前需在配置区填写正确的学号和姓名，打包后的文件名为"学号_姓名_M2交付.zip"。

====================================================================
交付物清单：
--------------------------------------------------------------------
| 文件 | 说明 | 来源 |
|------|------|------|
| r1.py | 工业级Pipeline（CLI+容错+死信） | 任务一产出 |
| r2.py | 混沌容错测试（异常注入+监控） | 任务二产出 |
| r3.py | README文档生成器 | 任务三产出 |
| README_M2.md | M2里程碑技术文档 | r3.py生成 |
| requirements_m2.txt | Python依赖环境 | pip freeze生成 |
| model.pkl | 训练好的随机森林分类器 | week_7产出 |
| week08_xxx.pdf | 实验任务书 | 课程提供 |
| dead_letter.log | 死信日志（异常数据记录） | r2.py运行时生成 |
| chaos_metrics.csv | 混沌测试监控指标 | r2.py运行时生成 |

====================================================================
使用示例：
--------------------------------------------------------------------
# 1. 先填写学号和姓名（在代码顶部的配置区）
STUDENT_ID = "2023123456"
STUDENT_NAME = "张三"

# 2. 运行打包脚本
python r4.py

# 3. 验证ZIP文件
# 检查 OUTPUT_DIR 下的 学号_姓名_M2交付.zip

注意事项：
- 必须先填写正确的STUDENT_ID和STUDENT_NAME
- dead_letter.log和chaos_metrics.csv需要先运行r2.py生成
- 打包前会自动检查所有文件是否存在
"""

import os
import zipfile
import shutil

# ============ 配置区（请填写） ============
STUDENT_ID = "学号"      # 例如: "2023123456"
STUDENT_NAME = "姓名"    # 例如: "张三"

# ============ 路径配置 ============
BASE_DIR = r'D:\VScode python\bigdata\week_8'
OUTPUT_DIR = r'D:\VScode python\bigdata'

# 需要打包的文件
FILES_TO_PACKAGE = [
    'r1.py',
    'r2.py',
    'r3.py',
    'README_M2.md',
    'requirements_m2.txt',
    'model.pkl',
    'week08_Milestone2联调测试与流处理阶段交付.pdf',
    'dead_letter.log',
    'chaos_metrics.csv',
]

# 打包后生成的文件
ZIP_NAME = f"{STUDENT_ID}_{STUDENT_NAME}_M2交付.zip"
ZIP_PATH = os.path.join(OUTPUT_DIR, ZIP_NAME)


def check_files():
    """检查所有文件是否存在"""
    print("=" * 60)
    print("M2 最终自检与打包递交")
    print("=" * 60)

    print("\n[1] 检查交付文件...")
    missing_files = []

    for filename in FILES_TO_PACKAGE:
        filepath = os.path.join(BASE_DIR, filename)
        if os.path.exists(filepath):
            size = os.path.getsize(filepath)
            print(f"    [OK] {filename} ({size:,} bytes)")
        else:
            print(f"    [MISSING] {filename} (缺失)")
            missing_files.append(filename)

    if missing_files:
        print(f"\n警告：以下文件缺失: {missing_files}")

    return len(missing_files) == 0


def package_zip():
    """打包所有交付物"""
    print("\n[2] 打包交付物...")

    # 创建zip文件
    with zipfile.ZipFile(ZIP_PATH, 'w', zipfile.ZIP_DEFLATED) as zipf:
        for filename in FILES_TO_PACKAGE:
            filepath = os.path.join(BASE_DIR, filename)
            if os.path.exists(filepath):
                arcname = f"week_8/{filename}"
                zipf.write(filepath, arcname)
                print(f"    [OK] 添加: {filename}")

    zip_size = os.path.getsize(ZIP_PATH)
    print(f"\n打包完成: {ZIP_PATH}")
    print(f"打包大小: {zip_size:,} bytes ({zip_size/1024/1024:.2f} MB)")


def main():
    print("=" * 60)
    print("M2 最终自检与打包递交")
    print("=" * 60)

    print(f"\n学生信息: {STUDENT_ID}_{STUDENT_NAME}")
    print(f"输出路径: {ZIP_PATH}")

    # 检查文件
    all_present = check_files()

    if not all_present:
        print("\n是否继续打包? (部分文件缺失)")
        # 继续打包，即使有缺失文件

    # 打包
    package_zip()

    print("\n" + "=" * 60)
    print("交付物清单:")
    print("=" * 60)
    for f in FILES_TO_PACKAGE:
        print(f"  - {f}")
    print("=" * 60)
    print(f"\n请将 {ZIP_PATH} 提交至系统")


if __name__ == '__main__':
    main()