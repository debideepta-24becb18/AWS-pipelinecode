import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql.functions import col, round as spark_round, year, month, to_date

args = getResolvedOptions(sys.argv, ['JOB_NAME'])

# EDIT THIS ONE LINE: put your actual bucket name here. No job parameters needed.
BUCKET_NAME = "my-pipleline-bucket-2026"
PROCESSED_PATH = f"s3://{BUCKET_NAME}/processed/"
CURATED_PATH = f"s3://{BUCKET_NAME}/curated/"

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# 1. Read cleansed data from Processed zone
df = spark.read.parquet(PROCESSED_PATH)
print(f"Row count read from processed zone: {df.count()}")
print(f"Columns found: {df.columns}")

# 2. Business transformations - at least 2 calculated columns
# Assumes an order_date column exists (adjust column names to match your dataset)
df = df.withColumn("total_amount", spark_round(col("quantity") * col("unit_price"), 2))

if "order_date" in df.columns:
    df = df.withColumn("order_date_parsed", to_date(col("order_date")))
    df = df.withColumn("order_year", year(col("order_date_parsed")))
    df = df.withColumn("order_month", month(col("order_date_parsed")))
else:
    # Fallback calculated column if no date field is present
    df = df.withColumn("high_value_flag", col("total_amount") > 500)

# 3. Write to Curated zone
# Bonus: partition by year/month and use Snappy compression
writer = df.write.mode("overwrite").option("compression", "snappy")

if "order_year" in df.columns and "order_month" in df.columns:
    writer = writer.partitionBy("order_year", "order_month")

writer.parquet(CURATED_PATH)
print(f"Row count written to curated zone: {df.count()}")

job.commit()
