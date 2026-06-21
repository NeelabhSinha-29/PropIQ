"""
PropIQ — HPI Ingestion Pipeline
Downloads and loads the UK House Price Index monthly summary.

This runs monthly, auto-constructs the download URL from the current date,
downloads the CSV, filters to London boroughs (E09 area codes),
and upserts into hpi_monthly table.

Usage:
    # Run manually (downloads the auto-detected month)
    python backend/pipeline/04_ingest_hpi.py

    # Run for a specific month (still downloads)
    python backend/pipeline/04_ingest_hpi.py --year 2026 --month 03

    # Use an already-downloaded local CSV instead of downloading
    python backend/pipeline/04_ingest_hpi.py --file ./data/UK-HPI-full-file-2026-04.csv --year 2026 --month 04
"""

import os
import time
import argparse
import requests
import pandas as pd
from datetime import datetime, date
from dateutil.relativedelta import relativedelta
from sqlalchemy import create_engine, text
from dotenv import load_dotenv

load_dotenv()

DATABASE_URL = os.getenv("DATABASE_URL", "sqlite:///propiq.db")
engine = create_engine(DATABASE_URL, echo=False)

# ── HPI download URL pattern ──────────────────────────────────────
# Confirmed from GOV.UK data downloads page
HPI_BASE_URL = "https://publicdata.landregistry.gov.uk/market-trend-data/house-price-index-data"

# London borough area codes start with E09
LONDON_CODE_PREFIX = "E09"

# Columns to keep from the full HPI file — drop everything we don't need
HPI_KEEP_COLUMNS = {
    "Date":                  "date",
    "RegionName":            "borough",
    "AreaCode":              "area_code",
    "AveragePrice":          "avg_price",
    "1m%Change":             "monthly_change",
    "12m%Change":            "annual_change",
    "SalesVolume":           "sales_volume",
    "Index":                 "hpi_index",
    "DetachedPrice":         "detached_price",
    "SemiDetachedPrice":     "semi_price",
    "TerracedPrice":         "terraced_price",
    "FlatPrice":             "flat_price",
    "FTBPrice":              "ftb_price",
    "FOOPrice":              "foo_price",
    "NewPrice":              "new_build_price",
    "OldPrice":              "existing_price",
    # Drop: IndexSA, AveragePriceSA (100% null for London boroughs per EDA)
}


def build_hpi_url(year: int, month: int) -> str:
    """Construct the HPI download URL for a given year/month."""
    return f"{HPI_BASE_URL}/UK-HPI-full-file-{year}-{month:02d}.csv"


def get_target_month() -> tuple[int, int]:
    """
    HPI is published with ~2 month lag.
    If today is June 2026, latest available is likely April 2026.
    """
    two_months_ago = datetime.now() - relativedelta(months=2)
    return two_months_ago.year, two_months_ago.month


def download_hpi(year: int, month: int) -> pd.DataFrame | None:
    """Download HPI CSV and return as DataFrame."""
    url = build_hpi_url(year, month)
    print(f"  Downloading: {url}")

    try:
        response = requests.get(url, timeout=60)
        response.raise_for_status()

        from io import StringIO
        df = pd.read_csv(StringIO(response.text), dtype=str, low_memory=False)
        print(f"  Downloaded {len(df):,} rows")
        return df

    except requests.exceptions.HTTPError as e:
        print(f"  HTTP Error: {e}")
        print(f"  URL may not exist yet — check release calendar")
        return None
    except Exception as e:
        print(f"  Error: {e}")
        return None


def load_local_hpi(filepath: str) -> pd.DataFrame | None:
    """Load an already-downloaded HPI CSV from disk instead of fetching it."""
    print(f"  Loading local file: {filepath}")
    try:
        df = pd.read_csv(filepath, dtype=str, low_memory=False)
        print(f"  Loaded {len(df):,} rows")
        return df
    except Exception as e:
        print(f"  Error: {e}")
        return None


def process_hpi(df: pd.DataFrame, year: int, month: int) -> pd.DataFrame:
    """Filter to London, clean, rename columns."""

    # ── Filter to London boroughs only ───────────────────────────
    df = df[df["AreaCode"].str.startswith(LONDON_CODE_PREFIX, na=False)].copy()

    # ── Normalize borough names ───────────────────────────────────
    # The HPI source labels one borough "City of Westminster", while
    # postcode_lookup/ppd_transactions (sourced from ONSPD/LAD files) use
    # "Westminster". Align here so all three tables join on the same name.
    df["RegionName"] = df["RegionName"].replace({"City of Westminster": "Westminster"})

    print(f"  London rows: {len(df):,} ({df['RegionName'].nunique()} boroughs)")

    # ── Keep only the columns we need ────────────────────────────
    cols_available = {k: v for k, v in HPI_KEEP_COLUMNS.items() if k in df.columns}
    df = df[list(cols_available.keys())].rename(columns=cols_available)

    # ── Parse date ────────────────────────────────────────────────
    df["date"] = pd.to_datetime(df["date"], dayfirst=True, errors="coerce").dt.date

    # ── Parse numerics ────────────────────────────────────────────
    numeric_cols = [
        "avg_price", "monthly_change", "annual_change", "sales_volume",
        "hpi_index", "detached_price", "semi_price", "terraced_price",
        "flat_price", "ftb_price", "foo_price", "new_build_price", "existing_price"
    ]
    for col in numeric_cols:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")

    # ── avg_price as integer ──────────────────────────────────────
    df["avg_price"] = df["avg_price"].astype("Int64")

    # ── Flag provisional rows ─────────────────────────────────────
    # The two most recent months have null sales_volume — these are provisional
    df["is_provisional"] = df["sales_volume"].isna()

    return df


def upsert_hpi(df: pd.DataFrame) -> tuple[int, int]:
    """
    Upsert HPI rows — update if borough+date exists, insert if not.
    Returns (rows_inserted, rows_updated).
    """
    inserted = 0
    updated = 0

    with engine.connect() as conn:
        for _, row in df.iterrows():
            # Check if row exists
            existing = conn.execute(text("""
                SELECT id FROM hpi_monthly 
                WHERE borough = :borough AND date = :date
            """), {"borough": row["borough"], "date": row["date"]}).fetchone()

            if existing:
                # Update existing row (handles revisions)
                conn.execute(text("""
                    UPDATE hpi_monthly SET
                        avg_price      = :avg_price,
                        monthly_change = :monthly_change,
                        annual_change  = :annual_change,
                        sales_volume   = :sales_volume,
                        hpi_index      = :hpi_index,
                        detached_price = :detached_price,
                        semi_price     = :semi_price,
                        terraced_price = :terraced_price,
                        flat_price     = :flat_price,
                        ftb_price      = :ftb_price,
                        foo_price      = :foo_price,
                        new_build_price = :new_build_price,
                        existing_price = :existing_price,
                        is_provisional = :is_provisional
                    WHERE borough = :borough AND date = :date
                """), row.to_dict())
                updated += 1
            else:
                # Insert new row
                conn.execute(text("""
                    INSERT INTO hpi_monthly
                        (borough, area_code, date, avg_price, monthly_change,
                         annual_change, sales_volume, hpi_index, detached_price,
                         semi_price, terraced_price, flat_price, ftb_price,
                         foo_price, new_build_price, existing_price, is_provisional)
                    VALUES
                        (:borough, :area_code, :date, :avg_price, :monthly_change,
                         :annual_change, :sales_volume, :hpi_index, :detached_price,
                         :semi_price, :terraced_price, :flat_price, :ftb_price,
                         :foo_price, :new_build_price, :existing_price, :is_provisional)
                """), row.to_dict())
                inserted += 1

        conn.commit()

    return inserted, updated


def ingest_hpi(year: int, month: int, local_file: str | None = None) -> None:
    """Main HPI ingestion function."""
    start = time.time()
    source_label = f"HPI_{year}-{month:02d}"
    print(f"\nIngesting HPI: {source_label}")

    status = "failed"
    error_message = None
    rows_inserted = 0
    rows_updated = 0

    try:
        # Load source data — from disk if --file was given, else download
        if local_file:
            df = load_local_hpi(local_file)
        else:
            df = download_hpi(year, month)
        if df is None:
            raise Exception(f"Failed to load HPI for {year}-{month:02d}")

        # Process
        df = process_hpi(df, year, month)

        # Upsert
        rows_inserted, rows_updated = upsert_hpi(df)
        status = "success"

        print(f"  Inserted: {rows_inserted}, Updated: {rows_updated}")

    except Exception as e:
        error_message = str(e)
        print(f"ERROR: {e}")

    duration = time.time() - start

    # ── Log the run ───────────────────────────────────────────────
    with engine.connect() as conn:
        conn.execute(text("""
            INSERT INTO ingestion_log 
                (source, status, rows_ingested, rows_updated,
                 duration_secs, error_message)
            VALUES 
                (:source, :status, :rows_in, :rows_up, :dur, :err)
        """), {
            "source": source_label,
            "status": status,
            "rows_in": rows_inserted,
            "rows_up": rows_updated,
            "dur": round(duration, 2),
            "err": error_message,
        })
        conn.commit()

    print(f"  Completed in {duration:.1f}s — status: {status}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Ingest HPI data into PropIQ database")
    parser.add_argument("--year",  type=int, help="Year e.g. 2026")
    parser.add_argument("--month", type=int, help="Month e.g. 3")
    parser.add_argument("--file",  type=str, help="Path to an already-downloaded HPI CSV (skips the download)")
    args = parser.parse_args()

    if args.year and args.month:
        year, month = args.year, args.month
    else:
        year, month = get_target_month()
        print(f"No date specified — using auto-detected month: {year}-{month:02d}")

    if args.file and not os.path.exists(args.file):
        print(f"File not found: {args.file}")
        exit(1)

    ingest_hpi(year, month, local_file=args.file)
