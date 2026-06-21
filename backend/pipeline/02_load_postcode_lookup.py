"""
PropIQ — Postcode Lookup Loader (updated for ONSPD May 2026)
Joins ONSPD main file + LAD names file to get postcode → borough name mapping.

Two source files needed:
  1. ONSPD_MAY_2026_UK.csv        — postcode + lad25cd code + lat/long
  2. LAD Local Authority District names and codes UK as at 04_25.csv
                                  — lad25cd code + borough name

Usage:
    python backend/pipeline/02_load_postcode_lookup.py
"""

import os
import time
import pandas as pd
from sqlalchemy import create_engine, text
from dotenv import load_dotenv

load_dotenv()

DATABASE_URL = os.getenv("DATABASE_URL", "sqlite:///propiq.db")
engine = create_engine(DATABASE_URL, echo=False)

# ── File paths ────────────────────────────────────────────────────
ONSPD_FILE = os.getenv(
    "ONSPD_FILE",
    "D:/PropIntel/PropIQ/data/ONSPD_MAY_2026/Data/ONSPD_MAY_2026_UK.csv"
)

LAD_FILE = os.getenv(
    "LAD_FILE",
    "D:/PropIntel/PropIQ/data/ONSPD_MAY_2026/Documents/LAD Local Authority District names and codes UK as at 04_25.csv"
)

LONDON_CODE_PREFIX = "E09"


def load_postcode_lookup() -> None:
    start = time.time()
    print("PropIQ — Postcode Lookup Loader")
    print("="*50)

    # ── Step 1: Load the LAD names file ──────────────────────────
    print("\nStep 1: Loading LAD borough names...")
    lad = pd.read_csv(LAD_FILE, encoding="utf-8-sig", dtype=str)
    lad.columns = ["area_code", "borough", "borough_welsh"]
    lad = lad[["area_code", "borough"]].copy()
    lad["area_code"] = lad["area_code"].str.strip()
    lad["borough"]   = lad["borough"].str.strip()

    lad_london = lad[lad["area_code"].str.startswith(LONDON_CODE_PREFIX, na=False)].copy()
    print(f"  London boroughs in LAD file: {len(lad_london)}")
    print(f"  Sample: {lad_london['borough'].head(3).tolist()}")

    # ── Step 2: Load ONSPD in chunks, filter to London ───────────
    print(f"\nStep 2: Loading ONSPD postcodes (filtering to London)...")
    print(f"  This may take 30-60 seconds...")

    london_codes = set(lad_london["area_code"].tolist())
    chunks     = []
    total_read = 0
    chunk_num  = 0

    reader = pd.read_csv(
        ONSPD_FILE,
        usecols=["pcds", "lad25cd", "lat", "long"],
        dtype=str,
        encoding="latin-1",
        low_memory=False,
        chunksize=100_000,
    )

    for chunk in reader:
        chunk_num  += 1
        total_read += len(chunk)
        london_chunk = chunk[chunk["lad25cd"].isin(london_codes)].copy()
        if not london_chunk.empty:
            chunks.append(london_chunk)
        if chunk_num % 10 == 0:
            print(f"  Processed {total_read:,} rows...")

    print(f"  Total rows read: {total_read:,}")

    # ── Step 3: Combine ───────────────────────────────────────────
    print("\nStep 3: Combining London postcodes...")
    df = pd.concat(chunks, ignore_index=True)
    print(f"  London postcodes found: {len(df):,}")

    # ── Step 4: Join borough names ────────────────────────────────
    print("\nStep 4: Joining borough names...")
    df = df.merge(lad_london, left_on="lad25cd", right_on="area_code", how="left")
    # lad_london's "area_code" column is now redundant with "lad25cd" (they were
    # the join keys, so they hold the same value). Drop it here — otherwise the
    # rename in Step 5 creates a second column also named "area_code", which
    # SQLAlchemy's to_sql() rejects as a duplicate column.
    df = df.drop(columns=["area_code"])

    # ── Step 5: Clean ─────────────────────────────────────────────
    df = df.rename(columns={
        "pcds":    "postcode",
        "lad25cd": "area_code",
        "lat":     "latitude",
        "long":    "longitude",
    })
    df["postcode"]  = df["postcode"].str.strip().str.upper()
    df["latitude"]  = pd.to_numeric(df["latitude"],  errors="coerce")
    df["longitude"] = pd.to_numeric(df["longitude"], errors="coerce")
    df = df.drop_duplicates(subset=["postcode"])
    df = df[["postcode", "borough", "area_code", "latitude", "longitude"]]

    print(f"  Unique postcodes: {len(df):,}")
    print(f"  Boroughs mapped:  {df['borough'].nunique()}")
    print(f"  Null boroughs:    {df['borough'].isna().sum()}")
    print(f"\n  Sample:")
    print(df.head(5).to_string(index=False))

    # ── Step 6: Load into database ────────────────────────────────
    print("\nStep 6: Loading into database...")
    df.to_sql("postcode_lookup", engine, if_exists="replace", index=False, chunksize=10_000)

    duration = time.time() - start
    print(f"\n✓ Done in {duration:.1f}s")
    print(f"  {len(df):,} postcodes across {df['borough'].nunique()} London boroughs")

    # ── Step 7: Log ───────────────────────────────────────────────
    with engine.connect() as conn:
        conn.execute(text("""
            INSERT INTO ingestion_log (source, status, rows_ingested, duration_secs, notes)
            VALUES (:source, :status, :rows, :dur, :notes)
        """), {
            "source": "ONS_postcode_lookup_MAY_2026",
            "status": "success",
            "rows":   len(df),
            "dur":    round(duration, 2),
            "notes":  f"{df['borough'].nunique()} London boroughs, {len(df):,} postcodes"
        })
        conn.commit()


if __name__ == "__main__":
    for path in [ONSPD_FILE, LAD_FILE]:
        if not os.path.exists(path):
            print(f"File not found: {path}")
            exit(1)
    load_postcode_lookup()
