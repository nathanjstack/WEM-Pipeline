from pathlib import Path
import pandas as pd

def load_bronze_file(raw_path: Path, fmt: str) -> pd.DataFrame:
    '''
    Handle bronze files while accounting for different formats from different sources.
    '''
    fmt = fmt.lower() # normalise file format
    if fmt == "csv":
        return pd.read_csv(raw_path)
    if fmt == "json":
        return pd.read_json(raw_path)
    raise ValueError(f"Unsupported format: {fmt}")

def normalize_timestamps(df: pd.DataFrame, ts_col: str, source_tz: str = "Australia/Perth") -> pd.DataFrame:
    '''
    Parse naive or offset timestamps, localize if naive, then convert to UTC for consistent storage
    '''
    parsed = pd.to_datetime(df[ts_col], errors="coerce") # convert strings into dt objects, corrupt dates to NaT
    if parsed.dt.tz is None: # check if there is a timezone offset
        parsed = parsed.dt.tz_localize(source_tz, ambiguous="NaT", nonexistent="shift_forward") # if no offset, add one for Perth time
    df[ts_col] = parsed.dt.tz_convert("UTC") # change to UTC time for consistency
    return df

def add_year_month_partitions(df: pd.DataFrame, ts_col: str) -> pd.DataFrame:
    df["year"] = df[ts_col].dt.year.astype("int32")
    return df

def write_silver_parquet(
    df: pd.DataFrame,
    silver_root: Path,
    dataset: str,
    partition_cols: list[str] | None = None,
) -> Path:
    out_dir = silver_root / dataset
    out_dir.mkdir(parents=True, exist_ok=True)

    # use parquet to save space with repetitive data
    df.to_parquet(
        out_dir,
        engine="pyarrow",
        index=False,
        partition_cols=partition_cols or ["year"],
    )
    return out_dir

def transform_to_silver(
    raw_path: Path,
    silver_root: Path,
    dataset: str,
    fmt: str,
    ts_col: str,
    source_tz: str = "Australia/Perth",
) -> Path:
    df = load_bronze_file(raw_path, fmt)
    df = normalize_timestamps(df, ts_col=ts_col, source_tz=source_tz)
    df = add_year_month_partitions(df, ts_col=ts_col)
    return write_silver_parquet(df, silver_root=silver_root, dataset=dataset)