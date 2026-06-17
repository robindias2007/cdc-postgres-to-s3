"""
CDC Parquet Transformer
Triggered by S3 PUT on DMS output bucket.
Converts CDC CSV files to partitioned Parquet.
"""
import awswrangler as wr
import pandas as pd
from datetime import datetime

TARGET_BUCKET = 'insurance-cdc-parquet'


def handler(event, context):
    bucket = event['Records'][0]['s3']['bucket']['name']
    key = event['Records'][0]['s3']['object']['key']

    df = wr.s3.read_csv(f's3://{bucket}/{key}', header=None)

    if df.empty:
        return {'statusCode': 200, 'body': 'Empty file'}

    # Determine table name from path (e.g. public/claims/file.csv)
    table_name = key.split('/')[1]

    # Detect if this is a CDC file (first column is I/U/D) or full load
    first_val = str(df.iloc[0, 0])
    is_cdc = first_val in ('I', 'U', 'D')

    if is_cdc:
        df.columns = ['operation'] + [f'col{i}' for i in range(1, len(df.columns))]
    else:
        df.columns = [f'col{i}' for i in range(len(df.columns))]

    # Add metadata
    df['_ingestion_time'] = datetime.utcnow().isoformat()
    df['_source_file'] = key

    # Write partitioned by date
    today = datetime.utcnow()
    path = f's3://{TARGET_BUCKET}/{table_name}/year={today.year}/month={today.month:02d}/day={today.day:02d}/'

    wr.s3.to_parquet(df=df, path=path, dataset=True, mode='append')

    print(f"Wrote {len(df)} rows to {path}")
    return {'statusCode': 200, 'body': f'{len(df)} rows as Parquet'}
