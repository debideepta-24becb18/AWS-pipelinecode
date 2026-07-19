import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql.functions import col

args = getResolvedOptions(sys.argv, ['JOB_NAME'])

# EDIT THIS ONE LINE: put your actual bucket name here. No job parameters needed.
BUCKET_NAME = "my-pipleline-bucket-2026"
RAW_PATH = f"s3://{BUCKET_NAME}/raw/"
PROCESSED_PATH = f"s3://{BUCKET_NAME}/processed/"

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

MANDATORY_COLUMNS = ["order_id", "product", "quantity", "unit_price"]

# 1. Read raw data
df = spark.read.option("header", "true").option("inferSchema", "true").csv(RAW_PATH)

print(f"Row count before cleansing: {df.count()}")

# 2. Remove duplicate records
df = df.dropDuplicates()

# 3. Remove rows with missing mandatory fields (covers both NULL and empty-string blanks from CSV)
for column in MANDATORY_COLUMNS:
    df = df.filter(col(column).isNotNull() & (col(column).cast("string") != ""))

print(f"Row count after cleansing: {df.count()}")

# 4. Convert to Parquet and write to Processed zone
df.write.mode("overwrite").parquet(PROCESSED_PATH)

job.commit()
