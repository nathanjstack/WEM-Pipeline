from datetime import date
import argparse
from pipeline.bronze import ingest, load_config, awst_today
from pipeline.silver import transform_to_silver
from pathlib import Path

def run_dataset(name: str, cfg: dict, period_start: date | None = None, end: date | None = None, silver: bool = True) -> None:
    raw_path = ingest(name, cfg=cfg, period_start=period_start, end=end)
    if silver and raw_path:
        ds_cfg = cfg["datasets"][name]
        transform_to_silver(
            raw_path=raw_path,
            silver_root=Path(cfg["global"]["silver_dir"]),
            dataset=name,
            fmt=ds_cfg["format"],
            ts_col=ds_cfg["ts_col"],
            key=ds_cfg["key"],                      # <- missing
            ts_format=ds_cfg.get("ts_format"),
            source_tz=cfg["global"].get("timezone", "Australia/Perth"),
            json_path=ds_cfg.get("json_path"),
            rename=ds_cfg.get("rename"),
            ts_file_level=ds_cfg.get("ts_file_level", False),
        )

def main():
    p = argparse.ArgumentParser(description="Download raw WEM data into bronze")
    p.add_argument("dataset", nargs="?", help="dataset name from the config")
    p.add_argument("--all", action="store_true", help="run every dataset")
    p.add_argument("--start", type=date.fromisoformat, help="period start, YYYY-MM-DD")
    p.add_argument("--end", type=date.fromisoformat, help="end date, YYYY-MM-DD")
    p.add_argument("--year", type=int, help="download one whole year")
    p.add_argument("--backfill", action="store_true", help="every year from history_start to now")
    p.add_argument("--bronze-only", action="store_true", help="skip the silver step")

    args = p.parse_args()
    if not args.all and not args.dataset:
        p.error("give a dataset name or --all")
    silver = not args.bronze_only

    config = load_config()
    history_start = config["global"]["history_start"] # for the weather API so it doesnt pull data before AEMO post-reform

    names = list(config["datasets"]) if args.all else [args.dataset]
    failed = []
    for name in names:
        try:
            if config["datasets"][name].get("period") == "snapshot":
                run_dataset(name, config, silver=silver)   # always just "pull current"
            elif args.backfill:
                for y in range(history_start.year, awst_today().year + 1):
                    run_dataset(name, config, period_start=max(date(y, 1, 1), history_start), silver=silver)
            elif args.year:
                run_dataset(name, config, period_start=date(args.year, 1, 1), silver=silver)
            else:
                run_dataset(name, config, period_start=args.start, end=args.end, silver=silver)
        except Exception as e:
            print(f"FAILED {name}: {e}")
            failed.append(name)
    if failed:
        raise SystemExit(1) # non-zero exit so a scheduler sees the failure

if __name__ == "__main__":
    main()