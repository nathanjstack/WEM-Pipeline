## WA Electricity Market Data Pipeline

A Python data pipeline that collects public data from Western Australia's Wholesale Electricity Market (WEM) and Perth weather data, cleans it into typed Parquet files, and loads it into PostgreSQL, running in Docker.

The aim is a a clean dataset containing data post-reform (October 10th, 2023) for analysing electricity prices, demand, and rooftop solar output against the weather. Eventually maybe this could be used to train a simple ML model to predict pricing.

## Architecture
Uses a medallion architecture, where in the bronze layer source files are saved exactly as downloaded, in the silver layer column names are translated to snake case, both UTC and AWST timestamps are included, with one Parquet file per year. Each silver dataset is then loaded into PostgreSQL.

## Current Datasets
| Dataset                                                   | Source     | Interval | From     |
| --------------------------------------------------------- | ---------- | -------- | -------- |
| Market clearing prices                                    | AEMO       | 5 min    | Oct 2023 |
| Reference trading price                                   | AEMO       | 30 min   | Oct 2023 |
| Operational demand and withdrawal                         | AEMO       | 5 min    | Oct 2023 |
| Estimated rooftop solar (DPV) generation                  | AEMO       | 5 min    | Oct 2023 |
| Perth weather (temperature, wind, cloud, solar radiation) | Open-Meteo | 1 hour   | Oct 2023 
Datasets, URLs, keys and timestamp formats are defined in `config/sources.yaml`, so adding a source needs no code changes.

Known characteristics of the data:

- Times are in AWST (UTC+8, no daylight saving), labelled by the start of the interval. A UTC column is stored alongside.
- AEMO's trading day runs 08:00 to 07:55, so each year's file starts at 08:00 on 1 January.
- Market clearing prices have a small number of real gaps from AEMO (85 missing 5-minute intervals in 2026). These are left as is and not filled.
- Rows with a `failure_reason` in the price data had their values replaced by AEMO.
- Open-Meteo's archive blends model data with forecasts. Forecasted values are updated on later runs, but may be removed or changed to avoid accidental analysis with predicted weather data that has not been confirmed yet.
- The ECMWF IFS weather model is being used for consistency, which was chosen over ERA5 due to having better resolution (coverage started in 2017, so this is not an issue.)
## How to Run
To run in Docker:
```zsh
cp .env.example .env          # then set your own DB_PASSWORD
docker compose up -d db       # start PostgreSQL
docker compose build pipeline

# fetch and clean every dataset from 2023 to today
docker compose run --rm pipeline python cli.py --all --backfill

# load silver into PostgreSQL
docker compose run --rm pipeline python -m pipeline.load
```

To run without Docker install `requirements.txt` in a virtual environment and use the same commands (just without the docker prefixes).
## Planned
### Planned Additional Datasets
- **Facility SCADA:** the output of each facilities generator
- **More weather locations and data**: currently the only location used is Perth Airport, ideally we need locations for the main factories / areas. Also need more variation in heights for wind speeds to catch not only wind cooling down solar panels, but also for higher turbines. Possible additional locations include:
	- **Mid West Wind Cluster (3 points):**
	    - **Geraldton / Walkaway:** `-28.918, 114.796` (Walkaway & Mumbida wind farms)
	    - **Warradarge / Yandin:** `-29.970, 115.360` (Captures Warradarge Stages 1 & 2 and Yandin—the single highest-concentration wind zone in WA)
	    - **Badgingarra:** `-30.380, 115.510` (Badgingarra & Emu Downs wind farms)
	- **Eastern Wheatbelt Dual-Hub (1–2 points):**
	    - **Merredin Solar / Collgar Wind:** `-31.545, 118.230` (Merredin Solar) and `-31.660, 118.460` (Collgar Wind—about 25 km southeast, which can see noticeable wind shear differences from the town site).
	- **South Coast (1 point):**
	    - **Albany:** `-35.060, 117.790` (Albany / Grasmere wind farms)
- A real prediction model won't have tomorrow's observed weather at prediction time, only a forecast. If we train from observed weather and predict using forecasts, the model learns from cleaner inputs than it will ever get when it's used. This means that pulling from Open-Mateo historical forecasts and storing them separately will also be neccessary.
- **Real-time outages and market advisories**: explain price spikes (such as a unit going offline). Updates every 30 minutes in a singular CSV file, which is why it has not yet been added.
### Planned Additional Changes
- dbt models: staging, a star schema, and a slowly changing dimension for facilities
- Marking when Open-Mateo data is forecast only / creating a separate table just for forecast data
- pytest tests and GitHub Actions CI
- Scheduled daily runs
- Cloud storage for bronze and silver

## Considerations / Limitations
* Currently the pipeline pulls full historical files every day (typically by year). A few of those on AEMO support data for just a day (possible even real time updates), which would be much more efficient.
* Before any analysis or training is done, those values that have been replaced by AEMO must be flagged.
* This currently pulls directly from AEMO Public Data URLs, but in future to avoid excessive traffic I intend to switch over to some API.
* 