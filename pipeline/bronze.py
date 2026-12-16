from datetime import date, datetime, timedelta, timezone
import calendar
from pathlib import Path
import requests
import yaml

AWST = timezone(timedelta(hours=8))

def load_config(path="config/sources.yaml"):
    with open(path) as f:
        return yaml.safe_load(f)    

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
            if window:   # e.g. weather: last 7 days
                period_start = today - timedelta(days=window)
                end = end or today
            else: # AEMO yearly files: current year
                period_start = date(today.year, 1, 1)

        url, params, resolved_end = build_request(spec, period_start, end=end, today=today)
    response = requests.get(url, params=params, timeout=timeout)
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