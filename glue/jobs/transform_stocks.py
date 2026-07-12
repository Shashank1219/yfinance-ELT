import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.dynamicframe import DynamicFrame
from pyspark.sql.functions import to_date, year, month, col, lag, round as spark_round
from pyspark.sql.window import Window

args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# Read from Catalog
dyf = glueContext.create_dynamic_frame.from_catalog(
    database="yfinance-raw",
    table_name="raw_stocks"
)
df = dyf.toDF()

# Type casting
df = df.withColumn("date", to_date(df["date"], "yyyy-MM-dd")) \
       .withColumn("year", year("date")) \
       .withColumn("month", month("date"))

# Null handling + dedup
df = df.dropna(subset=["open", "high", "low", "close", "volume"])
df = df.dropDuplicates(subset=["date", "ticker"])

row_count = df.count()
if row_count == 0:
    raise ValueError("No rows remain after cleaning — aborting job, not writing empty output.")

# Derived fields
window = Window.partitionBy("ticker").orderBy("date")
df = df.withColumn("prev_close", lag("close").over(window)) \
       .withColumn(
           "daily_return",
           spark_round((col("close") - col("prev_close")) / col("prev_close"), 6)
       ) \
       .drop("prev_close")

df = df.withColumn("trading_volume_usd", spark_round(col("close") * col("volume"), 2))

# Write + catalog registration
output_path = "s3://yfinance-elt/processed/stocks/"

sink = glueContext.getSink(
    connection_type="s3",
    path=output_path,
    enableUpdateCatalog=True,
    partitionKeys=["year", "month", "ticker"],
    transformation_ctx="processed_sink"
)
sink.setFormat("glueparquet")
sink.setCatalogInfo(catalogDatabase="yfinance-processed", catalogTableName="stocks")
sink.writeFrame(DynamicFrame.fromDF(df, glueContext, "final_df"))

print(f"Job complete. Rows written: {row_count}")
job.commit()