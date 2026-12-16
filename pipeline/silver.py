from pathlib import Path
import pandas as pd
import json, re

def load_bronze_file(raw_path, fmt, json_path=None):
    '''
    Handle bronze files of different formats, and also for weather data which is stored under hourly JSON 
    '''
    if fmt == "csv":
        return pd.read_csv(raw_path, low_memory=False)   # low_memory: Extracted At only has a value on row 1
    if fmt == "json":
        with open(raw_path) as f:
            data = json.load(f)
        if json_path:
            data = data[json_path]        # e.g. "hourly"
        return pd.DataFrame(data)         # dict of equal-length lists -> table
    raise ValueError(f"Unsupported format: {fmt}")

def normalize_timestamps(df, ts_col, ts_format=None, source_tz="Australia/Perth"):
    '''
    Keeps the AWST times and adds a UTC time copy. Takes ts_format which specifies to read day first in dates.
    '''
    parsed = pd.to_datetime(df[ts_col], format=ts_format, errors="coerce")
    if parsed.isna().any():
        raise ValueError(f"{parsed.isna().sum()} unparseable values in {ts_col}")
    if parsed.dt.tz is None:
        parsed = parsed.dt.tz_localize(source_tz)
    else:
        parsed = parsed.dt.tz_convert(source_tz)
    df[ts_col] = parsed                          # AWST, timezone-aware
    df[f"{ts_col}_utc"] = parsed.dt.tz_convert("UTC")
    return df

def add_year_partition(df: pd.DataFrame, ts_col: str) -> pd.DataFrame:
    df["year"] = df[ts_col].dt.year.astype("int32")
    return df

def write_silver_parquet(df, silver_root, dataset, key, partition_col="year"):
    out_dir = silver_root / dataset
    for value, part in df.groupby(partition_col):
        part_dir = out_dir / f"{partition_col}={value}"
        part_dir.mkdir(parents=True, exist_ok=True)
        path = part_dir / "part.parquet"
        new = part.drop(columns=partition_col)
        if path.exists():
            new = pd.concat([pd.read_parquet(path), new])
        new = new.drop_duplicates(subset=key, keep="last").sort_values(key)
        new.to_parquet(path, index=False)
    return out_dir

def snake(name): 
    '''
    Convert names to snake case (e.g Estimated DPV Generation (MW) -> estimated_dpv_generation_mw)
    '''
    return re.sub(r"[^0-9a-z]+", "_", name.strip().lower()).strip("_")

def transform_to_silver(raw_path, silver_root, dataset, fmt, ts_col, key,
                        ts_format=None, source_tz="Australia/Perth",
                        json_path=None, rename=None, ts_file_level=False):
    df = load_bronze_file(raw_path, fmt, json_path=json_path)
    df.columns = [snake(c) for c in df.columns]
    df = df.rename(columns=rename or {})
    if ts_file_level:
        # add 'extracted at' to every row in the facilities table
        df[ts_col] = df[ts_col].ffill()
    df = normalize_timestamps(df, ts_col, ts_format, source_tz)
    df = add_year_partition(df, ts_col)
    return write_silver_parquet(df, silver_root, dataset, key)


