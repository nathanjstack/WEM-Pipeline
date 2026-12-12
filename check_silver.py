import sys
import pandas as pd

dataset, ts_col, freq = sys.argv[1:4]
df = pd.read_parquet(f"data/silver/{dataset}")
print(df.shape)
print(df.dtypes)
print(df[ts_col].min(), "->", df[ts_col].max())
print("NaT:", df[ts_col].isna().sum())
print("duplicates:", df[ts_col].duplicated().sum())
full = pd.date_range(df[ts_col].min(), df[ts_col].max(), freq=freq)
print("missing intervals:", len(full.difference(df[ts_col])))
print(df.groupby(df[ts_col].dt.year).size())