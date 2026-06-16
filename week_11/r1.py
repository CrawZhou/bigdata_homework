
import pandas as pd
from sklearn.feature_extraction.text import TfidfVectorizer

df = pd.read_csv(r"D:\VScode python\bigdata\week_10\batch_1000_features.csv")

tfidf = TfidfVectorizer(analyzer='char', max_features=500)
X_text_sparse = tfidf.fit_transform(df['review'].fillna(''))

print("\n=== TF-IDF稀疏矩阵 ===")
print(f"稀疏矩阵形状: {X_text_sparse.shape}")
print(f"非零元素个数: {X_text_sparse.nnz}")
print(f"稀疏度: {1 - X_text_sparse.nnz / (X_text_sparse.shape[0] * X_text_sparse.shape[1]):.4f}")
