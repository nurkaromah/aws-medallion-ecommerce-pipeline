import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql.functions import col, lower, trim
## @params: [JOB_NAME]
args = getResolvedOptions(sys.argv, ['JOB_NAME'])

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

df_orders_raw = spark.read.parquet("s3://company-data-staging-parquet/orders/")
df_items_raw = spark.read.parquet("s3://company-data-staging-parquet/order_items/")
df_products_raw = spark.read.parquet("s3://company-data-staging-parquet/products/")

df_orders_clean = df_orders_raw \
    .dropna(subset=["order_id", "customer_id"]) \
    .dropDuplicates(["order_id"])

df_items_clean = df_items_raw \
    .dropna(subset=["order_id", "product_id"]) \
    .filter(col("price") > 0)

df_products_clean = df_products_raw \
    .dropna(subset=["product_id"]) \
    .dropDuplicates(["product_id"]) \
    .withColumn("product_category_name", lower(trim(col("product_category_name")))) \
    .na.fill({"product_category_name" : "unknown"})

spark_output_bucket = "s3://company-data-staging-parquet/"

df_orders_clean.write.mode("overwrite").parquet(f"{spark_output_bucket}staging_orders/")
df_items_clean.write.mode("overwrite").parquet(f"{spark_output_bucket}staging_order_items/")
df_products_clean.write.mode("overwrite").parquet(f"{spark_output_bucket}staging_products/")


job.commit()
