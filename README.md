# CDC Pipeline — PostgreSQL to S3 Data Lake

Change Data Capture pipeline that replicates an insurance policy database to S3 in near-real-time using AWS DMS, then transforms CDC records (inserts, updates, deletes) into partitioned Parquet for Athena querying.

## Why CDC?

Traditional batch ETL runs once a day — you're always 24 hours behind. CDC captures every INSERT, UPDATE, and DELETE as it happens by reading PostgreSQL's Write-Ahead Log (WAL). This gives you:

- Near-real-time replication (seconds, not hours)
- Complete audit trail (who changed what, when)
- No load on the source database (reads WAL, not tables)

## Architecture

```
┌─────────────┐     ┌──────────┐     ┌───────────────┐     ┌──────────┐     ┌────────┐
│ PostgreSQL  │────▶│ AWS DMS  │────▶│ S3 (CSV)      │────▶│  Lambda  │────▶│S3      │
│ (RDS)       │ WAL │ CDC Task │     │ dms-cdc-lake/ │  ┌──│ Parquet  │     │Parquet │
│             │     │          │     │               │  │  │Transform │     │        │
└─────────────┘     └──────────┘     └───────────────┘  │  └──────────┘     └───┬────┘
                                                         │                       │
                                                         │  ┌──────────┐     ┌───▼────┐
                                                         └──│Glue ETL  │────▶│ Athena │
                                                            │(alt path)│     │ Queries│
                                                            └──────────┘     └────────┘
```

## CDC Record Format

DMS outputs CDC records with an operation column:

| Op | Meaning |
|----|---------|
| I  | INSERT — new row |
| U  | UPDATE — changed row (full after-image) |
| D  | DELETE — removed row (only PK populated) |

Full load files have no operation column — just raw data.

## Source Schema

```sql
CREATE TABLE policies (
    policy_id VARCHAR(20) PRIMARY KEY,
    customer_name VARCHAR(100),
    policy_type VARCHAR(50),
    start_date DATE,
    end_date DATE,
    premium DECIMAL(10,2),
    region VARCHAR(50),
    status VARCHAR(20),
    updated_at TIMESTAMP DEFAULT NOW()
);

CREATE TABLE claims (
    claim_id VARCHAR(20) PRIMARY KEY,
    policy_id VARCHAR(20) REFERENCES policies(policy_id),
    claim_date DATE,
    incident_date DATE,
    claim_amount DECIMAL(10,2),
    claim_type VARCHAR(50),
    status VARCHAR(20),
    description TEXT,
    updated_at TIMESTAMP DEFAULT NOW()
);
```

## Lambda Transformer

Triggered on S3 PUT to the DMS output bucket. Converts CSV to Parquet with date partitioning:

```
s3://target-bucket/claims/year=2025/month=06/day=15/
```

Uses `awswrangler` (AWS SDK for pandas) Lambda layer for efficient Parquet writes.

## Glue ETL (Alternative)

For larger volumes, a Glue PySpark job reads the raw CDC CSV, applies column names, adds partition columns, and writes partitioned Parquet.

## Setup Notes

Key requirements that are easy to miss:
- RDS needs `rds.logical_replication = 1` in parameter group (requires reboot)
- Backup retention must be ≥ 1 day for logical replication
- DMS source endpoint needs SSL mode = `require` (RDS rejects non-SSL)
- DMS replication instance needs VPC route to RDS

## Files

```
├── lambda/
│   └── cdc_transformer.py    # S3-triggered CSV → Parquet
├── glue/
│   └── cdc_to_parquet.py     # PySpark alternative
├── sql/
│   └── create_tables.sql     # Source database schema
└── sample_data/
    ├── full_load.csv          # Initial load format
    └── cdc_changes.csv        # Ongoing CDC format
```

## Tech Stack

- AWS RDS PostgreSQL 16 (source)
- AWS DMS (replication)
- AWS Lambda + awswrangler (transformation)
- AWS Glue (PySpark alternative)
- AWS S3 (storage)
- AWS Athena (querying)
