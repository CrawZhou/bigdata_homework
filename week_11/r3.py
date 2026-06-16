
import pandas as pd
import numpy as np
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.preprocessing import OrdinalEncoder
from sklearn.model_selection import train_test_split
from scipy.sparse import hstack, csr_matrix
import lightgbm as lgb

# 读取数据
df = pd.read_csv(r"D:\VScode python\bigdata\week_10\batch_1000_features.csv")
llm_cols = ["cat", "sentiment", "category"]
df[llm_cols] = df[llm_cols].fillna("Unknown")

# TF-IDF特征
tfidf = TfidfVectorizer(analyzer='char', max_features=500)
X_text_sparse = tfidf.fit_transform(df['review'].fillna(''))

# LLM稠密特征
encoder = OrdinalEncoder()
X_dense = encoder.fit_transform(df[llm_cols])

# 融合特征
X_fused = hstack([X_text_sparse, csr_matrix(X_dense)])
y = df["label"]

print("消融实验\n")

# Baseline A: 传统NLP (只使用TF-IDF) =====
X_train_A, X_test_A, y_train_A, y_test_A = train_test_split(
    X_text_sparse, y, test_size=0.2, random_state=42
)
clf_A = lgb.LGBMClassifier(n_estimators=100, random_state=42, verbose=-1)
clf_A.fit(X_train_A, y_train_A)
y_pred_A = clf_A.predict(X_test_A)
acc_A = (y_pred_A == y_test_A).mean()

# Baseline B: 纯大模型 (只使用LLM特征) =====
X_train_B, X_test_B, y_train_B, y_test_B = train_test_split(
    X_dense, y, test_size=0.2, random_state=42
)
clf_B = lgb.LGBMClassifier(n_estimators=100, random_state=42, verbose=-1)
clf_B.fit(X_train_B, y_train_B)
y_pred_B = clf_B.predict(X_test_B)
acc_B = (y_pred_B == y_test_B).mean()

# Fused C: 异构融合 (TF-IDF + LLM特征) =====
X_train_C, X_test_C, y_train_C, y_test_C = train_test_split(
    X_fused, y, test_size=0.2, random_state=42
)
clf_C = lgb.LGBMClassifier(n_estimators=100, random_state=42, verbose=-1)
clf_C.fit(X_train_C, y_train_C)
y_pred_C = clf_C.predict(X_test_C)
acc_C = (y_pred_C == y_test_C).mean()

# 输出结果
print("消融对照表:")
print("-" * 50)
print(f"{'实验':<20} {'Accuracy':<15}")
print("-" * 50)
print(f"{'Baseline A (TF-IDF)':<22} {acc_A:<15.4f}")
print(f"{'Baseline B (LLM特征)':<20} {acc_B:<15.4f}")
print(f"{'Fused C (融合)':<20} {acc_C:<15.4f}")
print("-" * 50)

# 计算提升
if acc_A > 0:
    print(f"\nLLM特征提升: {(acc_C - acc_A) / acc_A * 100:.2f}% (相比TF-IDF)")
if acc_B > 0:
    print(f"融合提升: {(acc_C - acc_B) / acc_B * 100:.2f}% (相比纯LLM)")