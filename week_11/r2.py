
import pandas as pd
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.preprocessing import OrdinalEncoder
from scipy.sparse import hstack, csr_matrix

# 读取数据
df = pd.read_csv(r"D:\VScode python\bigdata\week_10\batch_1000_features.csv")

# TF-IDF稀疏矩阵
tfidf = TfidfVectorizer(analyzer='char', max_features=500)
X_text_sparse = tfidf.fit_transform(df['review'].fillna(''))
print(f"\nTF-IDF矩阵形状: {X_text_sparse.shape}")

# 1. 提取并数字化稠密特征
# LLM提取的软特征以及原表的硬特征
llm_cols = ["cat", "sentiment", "category"]
df[llm_cols] = df[llm_cols].fillna("Unknown")

# 将字符串离散特征映射为整数 (0, 1, 2...)
encoder = OrdinalEncoder()
X_dense = encoder.fit_transform(df[llm_cols])

print("\n稠密特征编码")
print(f"稠密特征形状: {X_dense.shape}")
print(f"编码列: {llm_cols}")
for i, col in enumerate(llm_cols):
    unique_vals = df[col].unique()
    print(f"  {col}: {len(unique_vals)} 个唯一值 -> {unique_vals[:5]}")

# 2. 水平拼接两类矩阵
X_fused = hstack([X_text_sparse, csr_matrix(X_dense)])
y = df["label"]  # 目标变量

print("\n融合特征")
print(f"融合后特征形状: {X_fused.shape}")
print(f"目标变量形状: {y.shape}")
print(f"目标变量分布:\n{y.value_counts()}")