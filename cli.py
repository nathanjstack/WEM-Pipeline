from datetime import date
import argparse
from pipeline.fetch import ingest, load_config, awst_today

def main():
    p = argparse.ArgumentParser(description="Download raw WEM data into bronze")
    p.add_argument("dataset", nargs="?", help="dataset name from the config")
    p.add_argument("--all", action="store_true", help="run every dataset")
    p.add_argument("--start", type=date.fromisoformat, help="period start, YYYY-MM-DD")
    p.add_argument("--end", type=date.fromisoformat, help="end date, YYYY-MM-DD")
    p.add_argument("--year", type=int, help="download one whole year")
    p.add_argument("--backfill", action="store_true", help="every year from history_start to now")

    args = p.parse_args()
    if not args.all and not args.dataset:
        p.error("give a dataset name or --all")

    config = load_config()
    history_start = config["global"]["history_start"] # for the weather API so it doesnt pull data before AEMO post-reform

    names = list(config["datasets"]) if args.all else [args.dataset]
    failed = []
    for name in names:
        try:
            if args.backfill:
                for y in range(history_start.year, awst_today().year + 1):
                    ingest(name, cfg=config,
                           period_start=max(date(y, 1, 1), history_start))
            elif args.year:
                ingest(name, cfg=config, period_start=date(args.year, 1, 1))
            else:
                ingest(name, cfg=config, period_start=args.start, end=args.end)
        except Exception as e:
            print(f"FAILED {name}: {e}")
            failed.append(name)
    if failed:
        raise SystemExit(1) # non-zero exit so a scheduler sees the failure

if __name__ == "__main__":
    main()