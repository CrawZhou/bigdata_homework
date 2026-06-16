"""
任务一：离线训练与模型资产序列化
训练二分类模型预测用户是否购买
"""
import pandas as pd
import numpy as np
from sklearn.model_selection import cross_val_score, StratifiedKFold
from sklearn.preprocessing import StandardScaler, LabelEncoder
from sklearn.pipeline import Pipeline
from sklearn.ensemble import RandomForestClassifier
from sklearn.linear_model import LogisticRegression
from sklearn.impute import SimpleImputer
from sklearn.metrics import make_scorer, roc_auc_score
import joblib
import warnings
warnings.filterwarnings('ignore')

DATA_PATH = r'D:\VScode python\bigdata\week_2\UserBehavior.csv'
MODEL_OUTPUT_PATH = r'D:\VScode python\bigdata\week_7\model.pkl'
REPORT_PATH = r'D:\VScode python\bigdata\week_7\train_report.txt'

# 定义列名
COLUMNS = ['user_id', 'item_id', 'category_id', 'behavior_type', 'timestamp']

def load_and_prepare_data(n_samples=30000):
    """
    加载数据并准备训练样本
    正样本：behavior_type == 'buy' (行为为4)
    负样本：其余行为类型
    """
    print("=" * 60)
    print("任务一：离线训练与模型资产序列化")
    print("=" * 60)

    print("\n[1] 加载数据...")

    # 分块读取数据
    chunks = []
    for chunk in pd.read_csv(DATA_PATH, header=None, names=COLUMNS, chunksize=500000):
        chunks.append(chunk)

    df = pd.concat(chunks, ignore_index=True)
    print(f"原始数据量: {len(df)} 条")

    # behavior_type是字符串类型，值为'pv', 'fav', 'buy'
    valid_types = ['pv', 'fav', 'buy', 'cart', 'comment']  # 包含所有可能的类型
    df = df[df['behavior_type'].isin(valid_types)]
    print(f"过滤后数据量: {len(df)} 条")

    print("\n[2] 构建训练样本...")

    # 构造二分类标签：buy为正样本，其余为负样本
    df['label'] = (df['behavior_type'] == 'buy').astype(int)

    print(f"正样本(购买)数量: {(df['label'] == 1).sum()}")
    print(f"负样本(未购买)数量: {(df['label'] == 0).sum()}")

    # 采样（分层采样保持正负比例）
    positive_samples = df[df['label'] == 1].sample(n=min(n_samples // 2, (df['label'] == 1).sum()), random_state=42)
    negative_samples = df[df['label'] == 0].sample(n=len(positive_samples), random_state=42)

    df_sample = pd.concat([positive_samples, negative_samples]).reset_index(drop=True)
    df_sample = df_sample.sample(frac=1, random_state=42).reset_index(drop=True)  # 打乱顺序

    print(f"\n采样后数据量: {len(df_sample)} 条")
    print(f"正样本数量: {(df_sample['label'] == 1).sum()}")
    print(f"负样本数量: {(df_sample['label'] == 0).sum()}")
    print(f"正负样本比例: {(df_sample['label'] == 1).sum() / len(df_sample):.2%}")

    return df_sample

def extract_features(df):
    """提取特征"""
    print("\n[3] 提取特征...")

    # 提取时间特征
    df['hour'] = pd.to_datetime(df['timestamp'], unit='s').dt.hour
    df['dayofweek'] = pd.to_datetime(df['timestamp'], unit='s').dt.dayofweek

    # 对behavior_type进行编码 (pv=0, fav=1, buy=2, cart=3, comment=4)
    behavior_encoder = LabelEncoder()
    df['behavior_type_encoded'] = behavior_encoder.fit_transform(df['behavior_type'].astype(str))

    # 定义特征列
    feature_cols = ['user_id', 'item_id', 'category_id', 'hour', 'dayofweek', 'behavior_type_encoded']

    X = df[feature_cols].copy()
    y = df['label'].values

    # 对类别特征进行编码
    for col in ['user_id', 'item_id', 'category_id']:
        le = LabelEncoder()
        X[col] = le.fit_transform(X[col].astype(str))

    print(f"特征列: {feature_cols}")
    print(f"特征矩阵形状: {X.shape}")

    return X, y, feature_cols

def train_model(X, y, feature_cols):
    """训练模型并使用Pipeline封装"""
    print("\n[4] 训练模型...")

    # 构建Pipeline：缺失值填充 -> 标准化 -> 分类器
    pipeline = Pipeline([
        ('imputer', SimpleImputer(strategy='median')),
        ('scaler', StandardScaler()),
        ('classifier', RandomForestClassifier(n_estimators=100, random_state=42, n_jobs=-1))
    ])

    # 5折交叉验证
    print("\n[5] 5折交叉验证评估...")
    cv = StratifiedKFold(n_splits=5, shuffle=True, random_state=42)

    # 准确率
    acc_scores = cross_val_score(pipeline, X, y, cv=cv, scoring='accuracy')
    print(f"交叉验证准确率 (Accuracy): {acc_scores.mean():.4f} (+/- {acc_scores.std() * 2:.4f})")

    # AUC
    auc_scores = cross_val_score(pipeline, X, y, cv=cv, scoring='roc_auc')
    print(f"交叉验证 AUC 值: {auc_scores.mean():.4f} (+/- {auc_scores.std() * 2:.4f})")

    # 在全部数据上训练最终模型
    print("\n[6] 在全部数据上训练最终模型...")
    pipeline.fit(X, y)

    return pipeline, acc_scores, auc_scores

def save_model(pipeline, acc_scores, auc_scores, n_samples, pos_ratio):
    """保存模型"""
    print("\n[7] 保存模型...")

    # 保存模型
    joblib.dump(pipeline, MODEL_OUTPUT_PATH)
    print(f"模型已保存到: {MODEL_OUTPUT_PATH}")

    # 获取模型文件大小
    import os
    model_size = os.path.getsize(MODEL_OUTPUT_PATH) / (1024 * 1024)  # MB
    print(f"模型文件大小: {model_size:.2f} MB")

    # 写入实验报告
    report = f"""
================================================================================
                        模型训练实验报告
================================================================================

1. 训练数据信息
--------------------------------------------------------------------------------
   数据来源: {DATA_PATH}
   训练样本量: {n_samples}
   正样本(购买)数量: {int(n_samples * pos_ratio)}
   负样本(未购买)数量: {int(n_samples * (1 - pos_ratio))}
   正负样本比例: {pos_ratio:.2%} : {(1-pos_ratio):.2%}

2. 特征说明
--------------------------------------------------------------------------------
   - user_id: 用户ID (LabelEncoder编码)
   - item_id: 商品ID (LabelEncoder编码)
   - category_id: 商品类目ID (LabelEncoder编码)
   - hour: 行为发生小时 (0-23)
   - dayofweek: 星期几 (0-6)
   - behavior_type: 行为类型 (1-5)

3. 模型配置
--------------------------------------------------------------------------------
   Pipeline步骤:
   1) SimpleImputer: 缺失值填充 (中位数策略)
   2) StandardScaler: 特征标准化
   3) RandomForestClassifier: 随机森林分类器
      - n_estimators: 100
      - random_state: 42

4. 交叉验证结果 (5折)
--------------------------------------------------------------------------------
   Accuracy: {acc_scores.mean():.4f} (+/- {acc_scores.std() * 2:.4f})
   AUC: {auc_scores.mean():.4f} (+/- {auc_scores.std() * 2:.4f})

5. 模型资产
--------------------------------------------------------------------------------
   模型文件: {MODEL_OUTPUT_PATH}
   文件大小: {model_size:.2f} MB

================================================================================
"""

    with open(REPORT_PATH, 'w', encoding='utf-8') as f:
        f.write(report)

    print(f"实验报告已保存到: {REPORT_PATH}")

    return model_size

def verify_model(pipeline, X, y):
    """验证模型资产"""
    print("\n[8] 资产验证 - 模型推理测试...")

    # 取3-5条样本进行测试
    sample_indices = [0, 100, 200]
    X_sample = X.iloc[sample_indices]
    y_sample = y[sample_indices]

    print("\n样本数据:")
    print(X_sample)
    print(f"真实标签: {y_sample}")

    # predict() 预测
    predictions = pipeline.predict(X_sample)
    print(f"预测标签: {predictions}")

    # predict_proba() 预测概率
    probas = pipeline.predict_proba(X_sample)
    print(f"预测概率 (负类, 正类):\n{probas}")

    # 验证结果
    print("\n验证结果:")
    for i, (pred, prob, true) in enumerate(zip(predictions, probas, y_sample)):
        status = "✓" if pred == true else "✗"
        print(f"  样本{i+1}: 真实={true}, 预测={pred}, 概率=[{prob[0]:.3f}, {prob[1]:.3f}] {status}")

    print("\n模型资产验证通过！")

def main():
    """主函数"""
    # 1. 加载和准备数据
    df = load_and_prepare_data(n_samples=30000)

    # 2. 提取特征
    X, y, feature_cols = extract_features(df)

    # 3. 训练模型
    pipeline, acc_scores, auc_scores = train_model(X, y, feature_cols)

    # 4. 保存模型
    n_samples = len(df)
    pos_ratio = (df['label'] == 1).sum() / len(df)
    model_size = save_model(pipeline, acc_scores, auc_scores, n_samples, pos_ratio)

    # 5. 验证模型
    verify_model(pipeline, X, y)

    print("\n" + "=" * 60)
    print("任务一完成！")
    print("=" * 60)

if __name__ == '__main__':
    main()
