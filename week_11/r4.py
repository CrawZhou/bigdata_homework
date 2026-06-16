

import pandas as pd
import numpy as np
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.preprocessing import OrdinalEncoder
from sklearn.model_selection import train_test_split
from scipy.sparse import hstack, csr_matrix, issparse
import lightgbm as lgb
import shap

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

# 训练模型
X_train, X_test, y_train, y_test = train_test_split(X_fused, y, test_size=0.2, random_state=42)
clf = lgb.LGBMClassifier(n_estimators=100, random_state=42, verbose=-1)
clf.fit(X_train, y_train)

# ===== SHAP分析 =====
print("=== SHAP特征贡献审计 ===\n")

# 计算SHAP值
explainer = shap.TreeExplainer(clf)
shap_values = explainer.shap_values(X_test)

# 稀疏矩阵转稠密
if issparse(shap_values):
    shap_values = shap_values.toarray()

# 构建特征名列表
tfidf_names = [f"tfidf_{i}" for i in range(500)]
feature_names = tfidf_names + ["cat", "sentiment", "category"]

print(f"特征总数: {len(feature_names)}")
print(f"TF-IDF特征: {len(tfidf_names)}")
print(f"LLM特征: {llm_cols}")

# ===== 选取样本绘制瀑布图 =====
sample_idx = 0
row_data = np.asarray(X_test[sample_idx].todense()).flatten()

explanation = shap.Explanation(
    values=shap_values[sample_idx].flatten(),
    base_values=float(explainer.expected_value),
    data=row_data,
    feature_names=feature_names
)

# 绘制瀑布图
shap.plots.waterfall(explanation, max_display=15)

# ===== 特征重要性分析 =====
print("\n=== LLM特征重要性 ===")
# 计算LLM特征的平均SHAP值
llm_shap_importance = np.abs(shap_values[:, len(tfidf_names):]).mean(axis=0)
for i, col in enumerate(llm_cols):
    print(f"{col}: {llm_shap_importance[i]:.4f}")

# 计算TF-IDF特征的平均SHAP值
tfidf_shap_importance = np.abs(shap_values[:, :len(tfidf_names)]).mean(axis=0)
print(f"\nTF-IDF平均SHAP: {tfidf_shap_importance.mean():.4f}")
print(f"LLM特征平均SHAP: {llm_shap_importance.mean():.4f}")