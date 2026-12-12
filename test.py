import pandas as pd
from pathlib import Path
from pipeline.silver import load_bronze_file, snake, normalize_timestamps

p = "data/bronze/estimated_dpv_generation/estimated_dpv_generation_2026-01-01_2026-12-12.csv"
df = load_bronze_file(p, "csv")
df.columns = [snake(c) for c in df.columns]
df = normalize_timestamps(df, "timestamp", "%d/%m/%Y %H:%M:%S")
print("after normalize:", df["timestamp"].isna().sum(), df["timestamp"].dtype)

Path("tmp_test").mkdir(exist_ok=True)
df.to_parquet("tmp_test/t.parquet", index=False)
back = pd.read_parquet("tmp_test/t.parquet")
print("after roundtrip:", back["timestamp"].isna().sum(), back["timestamp"].dtype)

real = pd.read_parquet("data/silver/estimated_dpv_generation/year=2026/part.parquet")
print("real file:", real["timestamp"].isna().sum(), len(real), real["timestamp"].dtype)