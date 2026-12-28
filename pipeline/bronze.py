from datetime import date, datetime, timedelta, timezone
import calendar
from pathlib import Path
import requests
import yaml
import time
import pandas as pd

def fetch(url, params, timeout=60, attempts=4):
    """GET with retries: dropped connections, timeouts and 429/5xx get retried with backoff."""
    for attempt in range(1, attempts + 1):
        try:
            response = requests.get(url, params=params, timeout=timeout)
            if response.status_code in (429, 500, 502, 503, 504):
                raise requests.HTTPError(f"HTTP {response.status_code}", response=response)
            response.raise_for_status()
            return response
        except (requests.ConnectionError, requests.Timeout,
                requests.exceptions.ChunkedEncodingError, requests.HTTPError) as e:
            status = getattr(e.response, "status_code", None) if isinstance(e, requests.HTTPError) else None
            if status and status not in (429, 500, 502, 503, 504):
                raise                      # 404 etc: retrying won't help
            if attempt == attempts:
                raise
            wait = 2 ** attempt            # 2, 4, 8 seconds
            print(f"  retry {attempt}/{attempts - 1} in {wait}s: {e}")
            time.sleep(wait)

AWST = timezone(timedelta(hours=8))

def load_config(path="config/sources.yaml"):
    with open(path) as f:
        return yaml.safe_load(f)  

def last_silver_date(config, dataset_name):
    """Latest timestamp date in silver for this dataset, or None if there is none yet."""
    path = Path(config["global"]["silver_dir"]) / dataset_name
    if not path.exists():
        return None
    ts_col = config["datasets"][dataset_name]["ts_col"]
    df = pd.read_parquet(path, columns=[ts_col])
    return df[ts_col].max().date() if len(df) else None  

def awst_today():
    return datetime.now(AWST).date()

def period_end(period_start, ptype, today=None):
    ref_today = today or awst_today()
    if ptype == "year":
        end = date(period_start.year, 12, 31) # if its a year, itll always end dec 31st
    elif ptype == "month":
        _, last_day = calendar.monthrange(period_start.year, period_start.month) # for months, need to find last day
        end = period_start.replace(day=last_day)
    else:
        end = period_start
    return min(end, ref_today)


def build_request(spec, period_start, end=None, today=None):
    url = spec["url"].format(
        year=period_start.year,
        month=period_start.month,
        day=period_start.day,
    )
    params = dict(spec.get("params") or {})
    # earlier of the requested end or today (avoid requesting future data)
    resolved_end = end or period_end(period_start, spec.get("period"), today=today)
    if "period_params" in spec:  # range only needed for weather data currently
        names = spec["period_params"]
        params[names["start"]] = period_start.isoformat()
        params[names["end"]] = resolved_end.isoformat()

    if "locations" in spec:
        locs = spec["locations"]
        params["latitude"] = ",".join(str(l["lat"]) for l in locs)
        params["longitude"] = ",".join(str(l["lon"]) for l in locs)
    return url, params, resolved_end


def ingest(dataset_name, cfg=None, period_start=None, end=None, timeout=30, out_dir="data/bronze"):
    config = cfg if cfg is not None else load_config()
    
    spec = config["datasets"][dataset_name]
    today = awst_today()
    snapshot = spec.get("period") == "snapshot"

    if snapshot:
        url, params = spec["url"], dict(spec.get("params") or {})
    else:
        if period_start is None:
            window = spec.get("daily_window_days")
            if window:  # e.g. weather: last N days, or from the last silver timestamp if older
                period_start = today - timedelta(days=window)
                last = last_silver_date(config, dataset_name)
                if last and last < period_start:
                    period_start = last          # catch up after missed runs
                end = end or today
            else: # AEMO yearly files: current year
                period_start = date(today.year, 1, 1)

        url, params, resolved_end = build_request(spec, period_start, end=end, today=today)
    response = fetch(url, params, timeout=timeout)
    response.raise_for_status()

    out_path = Path(out_dir) / dataset_name
    out_path.mkdir(parents=True, exist_ok=True)
    ext = spec.get("format") or ("json" if "json" in response.headers.get("Content-Type", "") else "csv")

    if snapshot:
        label = datetime.now(AWST).strftime("%Y-%m-%dT%H%M%S")
    else:
        resolved_end = end or period_end(period_start, spec.get("period"), today=today)
        label = f"{period_start.isoformat()}_{resolved_end.isoformat()}"

    file_path = out_path / f"{dataset_name}_{label}.{ext}"
    file_path.write_bytes(response.content)
    return file_path

if __name__ == "__main__":
    ingest("weather_perth", period_start=date(2026, 1, 1), end=date(2026, 12, 1))