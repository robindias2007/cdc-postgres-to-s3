# Architecture — CDC Postgres to S3

```mermaid
flowchart LR
    A[PostgreSQL OLTP] --> B[DMS Full Load + CDC]
    B --> C[Kinesis Stream]
    C --> D[Lambda Transformer]
    D --> E[S3 Parquet]
    E --> F[Glue Catalog]
    F --> G[Athena]
```

## Components

- **PostgreSQL OLTP** — Source transactional database with change data capture enabled
- **DMS Full Load + CDC** — AWS DMS performs initial full load then streams ongoing changes
- **Kinesis Stream** — Real-time stream buffering CDC events for downstream consumers
- **Lambda Transformer** — Transforms CDC records, applies schema, and converts to Parquet
- **S3 Parquet** — Partitioned Parquet files stored in S3 for efficient querying
- **Glue Catalog** — Metadata catalog registering tables and partitions for discovery
- **Athena** — Serverless SQL engine querying the replicated data in S3
