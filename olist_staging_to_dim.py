import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql.functions import col

## @params: [JOB_NAME]
args = getResolvedOptions(sys.argv, ['JOB_NAME'])

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

stg_customers = spark.read.parquet("s3://company-data-staging-parquet/customers/")
stg_products = spark.read.parquet("s3://company-data-staging-parquet/products/")

dim_customers = stg_customers.select(
    col("customer_id"),
    col("customer_unique_id"),
    col("customer_zip_code_prefix"),
    col("customer_city"),
    col("customer_state")
    ).dropDuplicates(["customer_id"])

dim_products = stg_products.select(
    col("product_id"),
    col("product_category_name"),
    col("product_name_lenght"),
    col("product_description_lenght"),
    col("product_photos_qty"),
    col("product_weight_g"),
    col("product_length_cm"),
    col("product_height_cm"),
    col("product_width_cm")
    ).dropDuplicates(["product_id"])

path_gold = "s3://company-data-production-curated"

dim_customers.write.mode("overwrite").parquet(f"{path_gold}/dim_customers/")
dim_products.write.mode("overwrite").parquet(f"{path_gold}/dim_products/")

job.commit()
