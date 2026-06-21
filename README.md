# PropIQ — London Property Intelligence Platform

PropIQ helps people compare London boroughs for property-purchasing decisions
using live UK government data, instead of word of mouth. It pulls together
HM Land Registry's Price Paid Data (every property sale) and the UK House
Price Index (official borough-level price trends), maps everything to the
33 London boroughs, and (in the next phase) serves it through a FastAPI
backend for comparison and recommendation queries.

## Project structure

```
PropIQ/
├── backend/
│   ├── db/
│   │   └── 01_create_schema.py       — creates the 4 SQLite/Postgres tables
│   └── pipeline/
│       ├── 02_load_postcode_lookup.py  — ONS postcode → borough mapping
│       ├── 03_ingest_ppd.py            — Price Paid Data (per-sale transactions)
│       └── 04_ingest_hpi.py            — House Price Index (monthly borough stats)
├── data/                              — gitignored; raw CSVs live here locally
├── notebooks/                         — exploratory analysis
├── frontend/                          — UI (not yet built)
├── venv/                              — Python 3.13 virtual environment
├── propiq.db                          — local SQLite database (gitignored)
├── requirements.txt
└── .env.template                      — copy to .env and fill in locally
```

## Database schema

Four tables (SQLite locally, PostgreSQL on Railway in production):

- **postcode_lookup** — every London postcode (~332k) mapped to its borough,
  area code, and lat/long. Source: ONS Postcode Directory (ONSPD) + LAD
  names file.
- **ppd_transactions** — individual property sales in London, deduplicated
  by `transaction_id`. Source: HM Land Registry Price Paid Data, yearly files.
- **hpi_monthly** — official monthly average price / index per borough,
  back to 1995. Source: UK House Price Index. One row per borough per month
  (`UniqueConstraint(borough, date)`).
- **ingestion_log** — a row per pipeline run: source, status, row counts,
  duration, errors. Useful for auditing what's been loaded and when.

## Setup

```bash
# From the repo root, with the venv already created:
venv\Scripts\activate
pip install -r requirements.txt
copy .env.template .env   # then fill in DATABASE_URL etc.
```

`DATABASE_URL` defaults to `sqlite:///propiq.db` if not set in `.env`.

## Running the pipeline

Run in order. Each step logs its result to `ingestion_log`.

```bash
# 1. Create the schema (only needed once, or after a schema change)
python backend/db/01_create_schema.py

# 2. Load the postcode → borough lookup
python backend/pipeline/02_load_postcode_lookup.py

# 3. Ingest Price Paid Data, one yearly file at a time
#    2022 and 2023 are published in two parts each — run both halves,
#    they upsert into the same table safely (transaction_id is the primary key)
python backend/pipeline/03_ingest_ppd.py --file data/pp-2022-part1.csv --label PPD_2022_part1
python backend/pipeline/03_ingest_ppd.py --file data/pp-2022-part2.csv --label PPD_2022_part2
python backend/pipeline/03_ingest_ppd.py --file data/pp-2023-part1.csv --label PPD_2023_part1
python backend/pipeline/03_ingest_ppd.py --file data/pp-2023-part2.csv --label PPD_2023_part2
python backend/pipeline/03_ingest_ppd.py --file data/pp-2024.csv --label PPD_2024
python backend/pipeline/03_ingest_ppd.py --file data/pp-2025.csv --label PPD_2025

# 4. Ingest the House Price Index
#    By default this downloads the latest available month automatically.
python backend/pipeline/04_ingest_hpi.py

#    Or point it at an already-downloaded file instead of fetching it:
python backend/pipeline/04_ingest_hpi.py --file data/UK-HPI-full-file-2026-04.csv --year 2026 --month 04
```

Where to get the PPD yearly files: the
[gov.uk Price Paid Data page](https://www.gov.uk/government/statistical-data-sets/price-paid-data-downloads)
lists direct CSV links per year. Save them into `data/`.

## Current data (as of last pipeline run)

- **postcode_lookup**: 332,637 postcodes across all 33 London boroughs, no nulls.
- **ppd_transactions**: 420,449 London sales, 2022–2025, no nulls in key fields.
- **hpi_monthly**: 12,408 rows, 33 boroughs, January 1995 – April 2026.

## Known data quirks (worth knowing before building on top of this)

- **Borough naming**: the HPI source labels one borough "City of Westminster";
  every other table (and the lookup file) calls it "Westminster".
  `04_ingest_hpi.py` normalizes this on ingest so all three tables join
  cleanly on `borough`.
- **Duplicate PPD records**: HM Land Registry's Price Paid Data is known to
  contain a small number of duplicate transaction rows (documented in their
  own changelog). The pipeline dedupes by `transaction_id` (the table's
  primary key) and `ingestion_log` records how many duplicates were skipped
  per run.
- **Price outliers**: the data legitimately includes very low (e.g. £1,
  non-market transfers) and very high (multi-hundred-million, often
  commercial/portfolio sales recorded as a single PPD transaction) prices.
  These are real records, not data errors — worth filtering or flagging
  explicitly in any analysis or API that assumes "typical" residential sales.

## Next phase

A FastAPI backend on top of this data:

- `GET /boroughs` — all boroughs with latest HPI stats
- `GET /boroughs/{borough}/history` — price history for a borough
- `GET /boroughs/compare?boroughs=Harrow,Redbridge,Croydon` — side-by-side comparison
- `GET /recommend?budget=450000&priorities=schools,transport` — ranked recommendations
