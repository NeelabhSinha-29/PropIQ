"""
PropIQ — PPD Ingestion Pipeline
Loads Price Paid Data into the database, London transactions only.

Handles:
  - Yearly files (2022, 2023, 2024, 2025) for historical load
  - Monthly file for ongoing updates
  - Duplicate handling (upsert by transaction_id)
  - Borough derivation from postcode lookup

Usage:
    # Load a yearly file
    python backend/pipeline/03_ingest_ppd.py --file ./data/pp-2024.csv --year 2024

    # Load current monthly update
    python backend/pipeline/03_ingest_ppd.py --file ./data/pp-2026-04.csv --monthly
"""

import os
import time
import argparse
import pandas as pd
from sqlalchemy import create_engine, text
from dotenv import load_dotenv

load_dotenv()

DATABASE_URL = os.getenv("DATABASE_URL", "sqlite:///propiq.db")
engine = create_engine(DATABASE_URL, echo=False)

# ── PPD column names (the CSV has no headers) ─────────────────────
# Source: https://www.gov.uk/guidance/about-the-price-paid-data
PPD_COLUMNS = [
    "transaction_id",
    "price",
    "date_of_transfer",
    "postcode",
    "property_type",
    "new_build",
    "duration",
    "paon",
    "saon",
    "street",
    "locality",
    "town",
    "district",
    "county",
    "ppd_category",
    "record_status",
]

# London postcodes — every London postcode starts with one of these
# This is our first fast filter before the borough lookup join
LONDON_POSTCODE_PREFIXES = (
    "E", "N", "NW", "SE", "SW", "W", "WC", "EC",
    "BR", "CR", "DA", "EN", "HA", "IG", "KT",
    "RM", "SM", "TW", "UB", "WD",
)

# Chunk size for reading large files — stays memory-efficient
CHUNK_SIZE = 50_000


def is_london_postcode(postcode: str) -> bool:
    """Quick prefix check before doing the full borough lookup."""
    if not postcode or pd.isna(postcode):
        return False
    pc = str(postcode).strip().upper()
    return pc.startswith(LONDON_POSTCODE_PREFIXES)


def load_borough_lookup() -> dict:
    """Load postcode → borough mapping from database into memory dict."""
    print("  Loading postcode → borough lookup...")
    with engine.connect() as conn:
        result = conn.execute(text(
            "SELECT postcode, borough, area_code FROM postcode_lookup"
        ))
        lookup = {row[0]: (row[1], row[2]) for row in result}
    print(f"  {len(lookup):,} postcodes in lookup")
    return lookup


def clean_ppd_chunk(df: pd.DataFrame, lookup: dict) -> pd.DataFrame:
    """
    Clean and filter one chunk of PPD data.
    Returns only London rows with borough attached.
    """
    # ── Drop record deletions and changes ────────────────────────
    # We only want additions (A) — changes (C) and deletions (D)
    # need more complex handling in production, skip for now
    if "record_status" in df.columns:
        df = df[df["record_status"] == "A"].copy()

    # ── Clean postcode ────────────────────────────────────────────
    df["postcode"] = df["postcode"].str.strip().str.upper()

    # ── Fast London filter ────────────────────────────────────────
    london_mask = df["postcode"].apply(
        lambda pc: any(
            str(pc).startswith(pfx) for pfx in LONDON_POSTCODE_PREFIXES
        ) if pd.notna(pc) else False
    )
    df = df[london_mask].copy()

    if df.empty:
        return df

    # ── Parse date ────────────────────────────────────────────────
    df["date_of_transfer"] = pd.to_datetime(
        df["date_of_transfer"], format="%Y-%m-%d %H:%M", errors="coerce"
    ).dt.date

    # ── Parse price ───────────────────────────────────────────────
    df["price"] = pd.to_numeric(df["price"], errors="coerce").astype("Int64")

    # ── Derive borough from postcode lookup ───────────────────────
    df["borough"] = df["postcode"].map(
        lambda pc: lookup.get(pc, (None, None))[0]
    )
    df["area_code"] = df["postcode"].map(
        lambda pc: lookup.get(pc, (None, None))[1]
    )

    # ── Drop rows with no borough match ──────────────────────────
    # These are likely postcodes outside Greater London boundary
    df = df[df["borough"].notna()].copy()

    # ── Select only columns that exist in our schema ──────────────
    schema_cols = [
        "transaction_id", "price", "date_of_transfer", "postcode",
        "property_type", "new_build", "duration", "paon", "saon",
        "street", "locality", "town", "district", "county",
        "ppd_category", "borough", "area_code",
    ]
    # Keep only columns that exist in both df and schema
    cols = [c for c in schema_cols if c in df.columns]
    return df[cols]


UPSERT_SQL = text("""
    INSERT OR IGNORE INTO ppd_transactions
    (transaction_id, price, date_of_transfer, postcode,
     property_type, new_build, duration, paon, saon,
     street, locality, town, district, county,
     ppd_category, borough, area_code)
    VALUES
    (:transaction_id, :price, :date_of_transfer, :postcode,
     :property_type, :new_build, :duration, :paon, :saon,
     :street, :locality, :town, :district, :county,
     :ppd_category, :borough, :area_code)
""")


def upsert_chunk(df: pd.DataFrame, conn) -> tuple[int, int]:
    """
    Insert rows, skip duplicates by transaction_id.
    Returns (rows_inserted, rows_skipped).

    Batched via executemany (passing a list of param dicts to one execute()
    call) instead of one execute() per row — for ~100k+ rows/year this is
    the difference between minutes and seconds, since each Python-level
    execute() call carries fixed overhead that dominates at row-by-row scale.

    Note: this also fixes a logging bug in the original per-row version,
    which counted every row that didn't raise an exception as "inserted" —
    but INSERT OR IGNORE silently no-ops on a duplicate transaction_id
    instead of raising, so duplicates were being counted as inserted. Here
    we measure the actual row-count delta before/after to get a true count.
    """
    if df.empty:
        return 0, 0

    before = conn.execute(text("SELECT COUNT(*) FROM ppd_transactions")).scalar()
    conn.execute(UPSERT_SQL, df.to_dict("records"))
    after = conn.execute(text("SELECT COUNT(*) FROM ppd_transactions")).scalar()

    inserted = after - before
    skipped = len(df) - inserted
    return inserted, skipped


def ingest_ppd(filepath: str, source_label: str) -> None:
    """Main ingestion function — processes file in chunks."""
    start = time.time()
    print(f"\nIngesting PPD: {filepath}")
    print(f"Source label: {source_label}")

    # ── Load borough lookup into memory once ──────────────────────
    lookup = load_borough_lookup()

    total_read = 0
    total_london = 0
    total_inserted = 0
    total_skipped = 0
    chunk_num = 0
    error_message = None

    try:
        # ── Read in chunks — memory efficient for large files ─────
        reader = pd.read_csv(
            filepath,
            header=None,
            names=PPD_COLUMNS,
            chunksize=CHUNK_SIZE,
            dtype=str,
            encoding="latin-1",
            low_memory=False,
        )

        with engine.connect() as conn:
            for chunk in reader:
                chunk_num += 1
                total_read += len(chunk)

                # Clean and filter
                clean = clean_ppd_chunk(chunk, lookup)
                total_london += len(clean)

                # Upsert to database
                ins, skip = upsert_chunk(clean, conn)
                total_inserted += ins
                total_skipped += skip
                conn.commit()

                # Progress update every 10 chunks
                if chunk_num % 10 == 0:
                    elapsed = time.time() - start
                    print(
                        f"  Chunk {chunk_num}: "
                        f"{total_read:,} read, "
                        f"{total_london:,} London, "
                        f"{total_inserted:,} inserted "
                        f"({elapsed:.0f}s)"
                    )

        status = "success"

    except Exception as e:
        status = "failed"
        error_message = str(e)
        print(f"ERROR: {e}")

    duration = time.time() - start

    # ── Summary ───────────────────────────────────────────────────
    print(f"\n{'='*50}")
    print(f"Completed: {source_label}")
    print(f"  Total rows read:     {total_read:,}")
    print(f"  London rows found:   {total_london:,}")
    print(f"  Rows inserted:       {total_inserted:,}")
    print(f"  Rows skipped:        {total_skipped:,}")
    print(f"  Duration:            {duration:.1f}s")
    print(f"  Status:              {status}")

    # ── Log the run ───────────────────────────────────────────────
    with engine.connect() as conn:
        conn.execute(text("""
            INSERT INTO ingestion_log 
                (source, status, rows_ingested, rows_skipped, 
                 duration_secs, notes, error_message)
            VALUES 
                (:source, :status, :rows_in, :rows_skip,
                 :dur, :notes, :err)
        """), {
            "source": source_label,
            "status": status,
            "rows_in": total_inserted,
            "rows_skip": total_skipped,
            "dur": round(duration, 2),
            "notes": f"{total_read:,} rows read, {total_london:,} London",
            "err": error_message,
        })
        conn.commit()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Ingest PPD data into PropIQ database")
    parser.add_argument("--file", required=True, help="Path to PPD CSV file")
    parser.add_argument("--label", required=False, help="Source label for logging e.g. PPD_2024")
    parser.add_argument("--monthly", action="store_true", help="Flag as monthly update")
    args = parser.parse_args()

    if not os.path.exists(args.file):
        print(f"File not found: {args.file}")
        exit(1)

    label = args.label or (
        f"PPD_monthly_{pd.Timestamp.now().strftime('%Y-%m')}"
        if args.monthly
        else f"PPD_{os.path.basename(args.file)}"
    )

    ingest_ppd(args.file, label)
