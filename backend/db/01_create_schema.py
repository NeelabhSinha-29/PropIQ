"""
PropIQ — Database Schema
Run this once to create all tables.

Usage:
    python backend/db/01_create_schema.py
"""

import os
from sqlalchemy import (
    create_engine, Column, String, Integer, Float,
    Date, Boolean, DateTime, Text, UniqueConstraint
)
from sqlalchemy.orm import declarative_base
from sqlalchemy.sql import func
from dotenv import load_dotenv

load_dotenv()

DATABASE_URL = os.getenv("DATABASE_URL", "sqlite:///propiq.db")

# SQLite fix — postgresql:// stays as-is, sqlite:/// stays as-is
engine = create_engine(DATABASE_URL, echo=False)
Base = declarative_base()


# ── Table 1: Postcode → Borough lookup ───────────────────────────
# Source: ONS Postcode Directory (free, ~2MB)
# Used to map PPD postcodes to London boroughs
class PostcodeLookup(Base):
    __tablename__ = "postcode_lookup"

    postcode = Column(String(10), primary_key=True)   # e.g. "HA1 2AB"
    borough  = Column(String(60), nullable=False)      # e.g. "Harrow"
    area_code = Column(String(10), nullable=False)     # e.g. "E09000015"
    latitude  = Column(Float, nullable=True)
    longitude = Column(Float, nullable=True)


# ── Table 2: Raw PPD transactions (London only) ───────────────────
# Source: HM Land Registry Price Paid Data
# One row per property sale — this is our analytics engine
class PPDTransaction(Base):
    __tablename__ = "ppd_transactions"

    # Land Registry unique ID per transaction
    transaction_id   = Column(String(40), primary_key=True)

    price            = Column(Integer, nullable=False)
    date_of_transfer = Column(Date, nullable=False)
    postcode         = Column(String(10), nullable=True)

    # D=Detached, S=Semi-Detached, T=Terraced, F=Flat, O=Other
    property_type    = Column(String(1), nullable=True)

    # Y=New build, N=Existing
    new_build        = Column(String(1), nullable=True)

    # F=Freehold, L=Leasehold
    duration         = Column(String(1), nullable=True)

    # Address fields
    paon             = Column(String(100), nullable=True)  # house number/name
    saon             = Column(String(100), nullable=True)  # flat/sub-building
    street           = Column(String(100), nullable=True)
    locality         = Column(String(100), nullable=True)
    town             = Column(String(100), nullable=True)
    district         = Column(String(100), nullable=True)
    county           = Column(String(100), nullable=True)

    # A=Standard, B=Additional
    ppd_category     = Column(String(1), nullable=True)

    # Derived from postcode via lookup table
    borough          = Column(String(60), nullable=True)
    area_code        = Column(String(10), nullable=True)

    # Pipeline metadata
    ingested_at      = Column(DateTime, server_default=func.now())


# ── Table 3: HPI monthly summary per borough ─────────────────────
# Source: UK House Price Index (ONS/Land Registry)
# Pre-aggregated official figures — used for headline stats
class HPIMonthly(Base):
    __tablename__ = "hpi_monthly"

    id               = Column(Integer, primary_key=True, autoincrement=True)
    borough          = Column(String(60), nullable=False)
    area_code        = Column(String(10), nullable=False)
    date             = Column(Date, nullable=False)

    # Core price metrics
    avg_price        = Column(Integer, nullable=True)
    monthly_change   = Column(Float, nullable=True)   # 1m%Change
    annual_change    = Column(Float, nullable=True)   # 12m%Change
    sales_volume     = Column(Float, nullable=True)   # nullable — recent months lag
    hpi_index        = Column(Float, nullable=True)   # base Jan 2015 = 100

    # Property type breakdown
    detached_price   = Column(Float, nullable=True)
    semi_price       = Column(Float, nullable=True)
    terraced_price   = Column(Float, nullable=True)
    flat_price       = Column(Float, nullable=True)

    # Buyer type
    ftb_price        = Column(Float, nullable=True)   # first time buyer
    foo_price        = Column(Float, nullable=True)   # former owner occupier

    # New vs existing
    new_build_price  = Column(Float, nullable=True)
    existing_price   = Column(Float, nullable=True)

    # Data quality flag
    # True = most recent 2 months (provisional, sales_volume likely null)
    is_provisional   = Column(Boolean, default=False)

    # Pipeline metadata
    ingested_at      = Column(DateTime, server_default=func.now())

    # One row per borough per month — enforce uniqueness
    __table_args__ = (
        UniqueConstraint('borough', 'date', name='uq_hpi_borough_date'),
    )


# ── Table 4: Pipeline ingestion log ──────────────────────────────
# Tracks every run — this is what makes it look production-grade
class IngestionLog(Base):
    __tablename__ = "ingestion_log"

    id            = Column(Integer, primary_key=True, autoincrement=True)
    run_at        = Column(DateTime, server_default=func.now())

    # Which source: 'PPD_2025', 'PPD_monthly', 'HPI_2026-03'
    source        = Column(String(50), nullable=False)

    status        = Column(String(20), nullable=False)  # success / failed / partial
    rows_ingested = Column(Integer, nullable=True)
    rows_skipped  = Column(Integer, nullable=True)
    rows_updated  = Column(Integer, nullable=True)

    # How long did it take?
    duration_secs = Column(Float, nullable=True)

    # Any errors or notes
    notes         = Column(Text, nullable=True)
    error_message = Column(Text, nullable=True)


# ── Create everything ─────────────────────────────────────────────
if __name__ == "__main__":
    print(f"Connecting to: {DATABASE_URL}")
    Base.metadata.create_all(engine)
    print("✓ Tables created:")
    for table in Base.metadata.tables:
        print(f"  - {table}")
