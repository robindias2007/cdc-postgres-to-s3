"""
Glue ETL Job: CDC CSV → Partitioned Parquet
Alternative to Lambda for high-volume CDC processing.
"""
import sys
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql.functions import lit
from datetime import datetime

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)

# Read raw CDC files
df = spark.read.option("header", "false").csv("s3://dms-insurance-cdc-lake/public/claims/")

# Apply column names
columns = ['operation', 'claim_id', 'policy_id', 'claim_date', 'incident_date',
           'claim_amount', 'claim_type', 'status', 'description', 'updated_at']
df = df.toDF(*columns[:len(df.columns)])

# Add partition columns
today = datetime.utcnow()
df = df.withColumn("year", lit(str(today.year)))
df = df.withColumn("month", lit(f"{today.month:02d}"))
df = df.withColumn("day", lit(f"{today.day:02d}"))

# Write partitioned Parquet
df.write.mode("append").partitionBy("year", "month", "day") \
    .parquet("s3://insurance-cdc-parquet/glue-output/claims/")

job.commit()
