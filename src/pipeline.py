"""Extract World Bank indicators, transform with Pandas, and load to PostgreSQL."""

from __future__ import annotations

import logging
import os
import sys
from typing import Any

import pandas as pd
import requests
from dotenv import load_dotenv
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler("etl_pipeline.log", encoding="utf-8"),
    ],
)
logger = logging.getLogger(__name__)

COUNTRY_CODE = "IND"
INDICATORS = {
    "NY.GDP.MKTP.CD": "GDP (current US$)",
    "SP.POP.TOTL": "Population, total",
}
TABLE_NAME = "india_economic_indicators"
API_BASE_URL = "https://api.worldbank.org/v2/country"


def get_database_url():
    """Build a PostgreSQL connection URL from environment variables."""
    required = ["DB_HOST", "DB_PORT", "DB_NAME", "DB_USER", "DB_PASSWORD"]
    missing = [key for key in required if not os.getenv(key)]
    if missing:
        raise ValueError(
            "Missing database settings in .env: " + ", ".join(missing)
        )

    return URL.create(
        drivername="postgresql+psycopg2",
        username=os.environ["DB_USER"],
        password=os.environ["DB_PASSWORD"],
        host=os.environ["DB_HOST"],
        port=int(os.environ["DB_PORT"]),
        database=os.environ["DB_NAME"],
    )


def extract_indicator(
    session: requests.Session, indicator_code: str, indicator_name: str
) -> list[dict[str, Any]]:
    """Fetch one indicator's historical values for India from World Bank."""
    url = f"{API_BASE_URL}/{COUNTRY_CODE}/indicator/{indicator_code}"
    params = {"format": "json", "per_page": 100}

    logger.info("Extracting %s (%s)", indicator_name, indicator_code)
    response = session.get(url, params=params, timeout=30)
    response.raise_for_status()

    payload = response.json()
    if not isinstance(payload, list) or len(payload) < 2 or payload[1] is None:
        logger.warning("No records returned for %s", indicator_code)
        return []

    records = []
    for item in payload[1]:
        country = item.get("country") or {}
        indicator = item.get("indicator") or {}
        records.append(
            {
                "country_code": COUNTRY_CODE,
                "country_name": country.get("value", "India"),
                "indicator_code": indicator_code,
                "indicator_name": indicator_name,
                "year": item.get("date"),
                "value": item.get("value"),
            }
        )

    logger.info("Received %d raw records for %s", len(records), indicator_code)
    return records


def extract_data() -> pd.DataFrame:
    """Extract all configured indicators and combine their records."""
    all_records: list[dict[str, Any]] = []

    with requests.Session() as session:
        session.headers.update({"User-Agent": "python-api-postgresql-etl/1.0"})
        for code, name in INDICATORS.items():
            all_records.extend(extract_indicator(session, code, name))

    if not all_records:
        raise RuntimeError("The API returned no data. Please try again later.")

    return pd.DataFrame(all_records)


def transform_data(raw_df: pd.DataFrame) -> pd.DataFrame:
    """Clean, type-cast, validate, and deduplicate the extracted data."""
    df = raw_df.copy()

    df["year"] = pd.to_numeric(df["year"], errors="coerce")
    df["value"] = pd.to_numeric(df["value"], errors="coerce")

    before = len(df)
    df = df.dropna(subset=["year", "value"])
    df["year"] = df["year"].astype(int)
    df = df[df["value"] >= 0]
    df = df.drop_duplicates(
        subset=["country_code", "indicator_code", "year"], keep="last"
    )

    df = df[
        [
            "country_code",
            "country_name",
            "indicator_code",
            "indicator_name",
            "year",
            "value",
        ]
    ].sort_values(["indicator_code", "year"])

    logger.info(
        "Transformation complete: %d rows before cleaning, %d rows after cleaning",
        before,
        len(df),
    )

    if df.empty:
        raise RuntimeError("No valid rows remain after data cleaning.")

    return df


def create_table(engine) -> None:
    """Create the destination table and its composite primary key."""
    create_table_sql = f"""
    CREATE TABLE IF NOT EXISTS {TABLE_NAME} (
        country_code VARCHAR(3) NOT NULL,
        country_name VARCHAR(100) NOT NULL,
        indicator_code VARCHAR(30) NOT NULL,
        indicator_name VARCHAR(150) NOT NULL,
        year INTEGER NOT NULL,
        value DOUBLE PRECISION NOT NULL CHECK (value >= 0),
        loaded_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY (country_code, indicator_code, year)
    );
    """
    with engine.begin() as connection:
        connection.execute(text(create_table_sql))


def load_data(df: pd.DataFrame, engine) -> int:
    """Upsert transformed rows into PostgreSQL and return rows processed."""
    insert_sql = text(
        f"""
        INSERT INTO {TABLE_NAME} (
            country_code, country_name, indicator_code,
            indicator_name, year, value
        )
        VALUES (
            :country_code, :country_name, :indicator_code,
            :indicator_name, :year, :value
        )
        ON CONFLICT (country_code, indicator_code, year)
        DO UPDATE SET
            country_name = EXCLUDED.country_name,
            indicator_name = EXCLUDED.indicator_name,
            value = EXCLUDED.value,
            loaded_at = CURRENT_TIMESTAMP;
        """
    )

    records = df.to_dict(orient="records")
    with engine.begin() as connection:
        connection.execute(insert_sql, records)

    logger.info("Loaded/upserted %d rows into PostgreSQL", len(records))
    return len(records)


def main() -> None:
    """Run the complete extract-transform-load workflow."""
    logger.info("Starting India economic indicators ETL pipeline")

    try:
        raw_df = extract_data()
        clean_df = transform_data(raw_df)

        engine = create_engine(get_database_url(), pool_pre_ping=True)
        try:
            create_table(engine)
            rows_loaded = load_data(clean_df, engine)
        finally:
            engine.dispose()

        logger.info("ETL pipeline completed successfully. Rows processed: %d", rows_loaded)

    except Exception:
        logger.exception("ETL pipeline failed")
        raise


if __name__ == "__main__":
    main()
