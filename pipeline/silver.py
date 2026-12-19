from pathlib import Path
import pandas as pd
import json, re

def load_bronze_file(raw_path, fmt, json_path=None, locations=None):
    if fmt == "csv":
        return pd.read_csv(raw_path, low_memory=False)
    if fmt == "json":
        with open(raw_path) as f:
            data = json.load(f)
        blocks = data if isinstance(data, list) else [data] 
        frames = []
        for i, block in enumerate(blocks):
            part = pd.DataFrame(block[json_path] if json_path else block)
            if locations:
                part["location"] = locations[i]["name"] 
                part["region"] = locations[i]["region"]
            frames.append(part)
        return pd.concat(frames, ignore_index=True)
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
    Convert names to snake case ( e.g Estimated DPV Generation (MW) -> estimated_dpv_generation_mw )
    '''
    return re.sub(r"[^0-9a-z]+", "_", name.strip().lower()).strip("_")

def transform_to_silver(raw_path, silver_root, dataset, fmt, ts_col, key,
                        ts_format=None, source_tz="Australia/Perth",
                        json_path=None, rename=None, ts_file_level=False,
                        locations=None):
    df = load_bronze_file(raw_path, fmt, json_path=json_path, locations=locations)
    df.columns = [snake(c) for c in df.columns]
    df = df.rename(columns=rename or {})
    if ts_file_level:
        # for file level timestamps (such as facilities), keep the extracted at column and expand to all rows
        df[ts_col] = df[ts_col].replace(r"^\s*$", pd.NA, regex=True).ffill()
    elif ts_col != "extracted_at":
        # AEMO writes extracted_at on one row per file, can drop it and instead track which bronze file it belongs to
        df = df.drop(columns=["extracted_at"], errors="ignore")
    df["source_file"] = Path(raw_path).name
    df = normalize_timestamps(df, ts_col, ts_format, source_tz)
    df = add_year_partition(df, ts_col)
    return write_silver_parquet(df, silver_root, dataset, key)


