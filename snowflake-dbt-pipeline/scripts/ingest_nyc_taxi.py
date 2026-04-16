"""
NYC TLC Taxi Data Ingestion Script
Fetches Parquet files from NYC Open Data and loads into Snowflake RAW layer.
"""

import os
import logging
import requests
import pandas as pd
import snowflake.connector
from snowflake.connector.pandas_tools import write_pandas
from datetime import datetime
from dotenv import load_dotenv

load_dotenv()
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

# NYC TLC base URL for Yellow Taxi Parquet files
BASE_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data"


def get_snowflake_connection():
    """Create and return a Snowflake connection."""
    return snowflake.connector.connect(
        user=os.getenv("SNOWFLAKE_USER"),
        password=os.getenv("SNOWFLAKE_PASSWORD"),
        account=os.getenv("SNOWFLAKE_ACCOUNT"),
        warehouse=os.getenv("SNOWFLAKE_WAREHOUSE"),
        database=os.getenv("SNOWFLAKE_DATABASE"),
        schema=os.getenv("SNOWFLAKE_RAW_SCHEMA", "RAW"),
        role=os.getenv("SNOWFLAKE_ROLE"),
    )


def fetch_nyc_taxi_data(year: int, month: int) -> pd.DataFrame:
    """
    Download NYC Yellow Taxi Parquet file for a given year/month.

    Args:
        year: Year of data (e.g. 2024)
        month: Month of data (1-12)

    Returns:
        DataFrame with raw trip records
    """
    url = f"{BASE_URL}/yellow_tripdata_{year}-{month:02d}.parquet"
    logger.info(f"Fetching data from: {url}")

    response = requests.get(url, timeout=120)
    response.raise_for_status()

    tmp_path = f"/tmp/yellow_tripdata_{year}_{month:02d}.parquet"
    with open(tmp_path, "wb") as f:
        f.write(response.content)

    df = pd.read_parquet(tmp_path)
    logger.info(f"Loaded {len(df):,} rows for {year}-{month:02d}")
    return df


def clean_dataframe(df: pd.DataFrame) -> pd.DataFrame:
    """Apply basic cleaning before loading to Snowflake."""
    # Normalize column names to uppercase for Snowflake
    df.columns = [col.upper() for col in df.columns]

    # Drop rows with null pickup/dropoff times
    df = df.dropna(subset=["TPEP_PICKUP_DATETIME", "TPEP_DROPOFF_DATETIME"])

    # Filter out obviously bad records
    df = df[df["TRIP_DISTANCE"] > 0]
    df = df[df["FARE_AMOUNT"] > 0]
    df = df[df["PASSENGER_COUNT"] > 0]

    # Add ingestion metadata
    df["_INGESTED_AT"] = datetime.utcnow()
    df["_SOURCE"] = "nyc_tlc_open_data"

    logger.info(f"After cleaning: {len(df):,} rows remain")
    return df


def load_to_snowflake(df: pd.DataFrame, table_name: str = "RAW_NYC_TAXI_TRIPS"):
    """
    Load a cleaned DataFrame into Snowflake using write_pandas.

    Args:
        df: Cleaned DataFrame to load
        table_name: Target Snowflake table name
    """
    conn = get_snowflake_connection()
    try:
        success, nchunks, nrows, _ = write_pandas(
            conn=conn,
            df=df,
            table_name=table_name,
            auto_create_table=True,
            overwrite=False,
        )
        if success:
            logger.info(f"✅ Loaded {nrows:,} rows into {table_name} in {nchunks} chunks")
        else:
            raise RuntimeError("write_pandas reported failure")
    finally:
        conn.close()


def run_ingestion(year: int, month: int):
    """Full ingestion run for a single month."""
    logger.info(f"Starting ingestion for {year}-{month:02d}")
    df = fetch_nyc_taxi_data(year, month)
    df = clean_dataframe(df)
    load_to_snowflake(df)
    logger.info(f"✅ Ingestion complete for {year}-{month:02d}")


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Ingest NYC Taxi data into Snowflake")
    parser.add_argument("--year", type=int, default=2024, help="Year (e.g. 2024)")
    parser.add_argument("--month", type=int, default=1, help="Month (1-12)")
    args = parser.parse_args()

    run_ingestion(args.year, args.month)
