import os
import pandas as pd
from dotenv import load_dotenv
from sqlalchemy import create_engine, text

from pipeline.bronze import load_config


def get_engine():
    """Connect to the Postgres container, using the details in .env."""
    load_dotenv()
    user = os.getenv("DB_USER")
    password = os.getenv("DB_PASSWORD")
    host = os.getenv("DB_HOST", "localhost")
    name = os.getenv("DB_NAME")
    port = os.getenv("DB_PORT")
    url = f"postgresql+psycopg://{user}:{password}@{host}:{port}/{name}"
    return create_engine(url)


def load_dataset(name, spec, engine):
    """Read one silver dataset and copy it into a Postgres table."""
    df = pd.read_parquet(f"data/silver/{name}")
    # year is only a folder name, extracted_at is mostly empty, both can be removed
    drop = ["year"] + (["extracted_at"] if spec.get("ts_col") != "extracted_at" else [])
    df = df.drop(columns=drop, errors="ignore")
    df.to_sql(
        name,
        engine,
        schema="raw",
        if_exists="replace",   # drop and recreate the table each time
        index=False,
        chunksize=50_000,      # insert in batches
    )
    return len(df)


def load_all():
    '''
    Move through and load all datasets into PostgreSQL
    '''
    engine = get_engine()
    with engine.begin() as conn:
        conn.execute(text("CREATE SCHEMA IF NOT EXISTS raw"))

    config = load_config()
    for name, spec in config["datasets"].items():
        rows = load_dataset(name, spec, engine)
        print(f"loaded raw.{name}: {rows} rows")


if __name__ == "__main__":
    load_all()