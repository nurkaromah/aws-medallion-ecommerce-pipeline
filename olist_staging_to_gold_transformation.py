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


PATH_SILVER = 's3://company-data-staging-parquet'
PATH_GOLD = "s3://company-data-production-curated"

print("=== Step 1 : Read Clean the Data from silver layer ===")
stg_customers   = spark.read.parquet(f"{PATH_SILVER}/customers/")
stg_products    = spark.read.parquet(f"{PATH_SILVER}/products/")
stg_orders      = spark.read.parquet(f"{PATH_SILVER}/orders/")
stg_order_items = spark.read.parquet(f"{PATH_SILVER}/order_items/")

print("=== Step 2: Make Dimention Tables ===")
dim_customers = stg_customers.select(
    col("customer_id"), col("customer_unique_id"), col("customer_zip_code_prefix"),
    col("customer_city"), col("customer_state")
    ).dropDuplicates(["customer_id"])

dim_products = stg_products.select(
    col("product_id"), col("product_category_name"), col("product_name_lenght"),
    col("product_description_lenght"), col("product_photos_qty"), col("product_weight_g"),
    col("product_length_cm"), col("product_height_cm"), col("product_width_cm")
    ).dropDuplicates(["product_id"])

print("=== Step 3 : Make Fact Tables ===")

fact_sales = stg_order_items.join(
    stg_orders, stg_order_items.order_id == stg_orders.order_id, "inner"
    ).filter(
        col("order_status")=="delivered"
    ).select(
        stg_order_items.order_id, stg_order_items.order_item_id,stg_orders.customer_id,
        stg_order_items.product_id, stg_order_items.seller_id, stg_orders.order_status,
        stg_orders.order_purchase_timestamp, stg_orders.order_approved_at,
        stg_orders.order_delivered_carrier_date, stg_orders.order_delivered_customer_date,
        stg_orders.order_estimated_delivery_date, stg_order_items.price, stg_order_items.freight_value
        )

print("=== Step 4 : Store the result to S3 Gold Layer ===")
dim_customers.write.mode("overwrite").parquet(f"{PATH_GOLD}/dim_customers/")
dim_products.write.mode("overwrite").parquet(f"{PATH_GOLD}/dim_products/")
fact_sales.write.mode("overwrite").parquet(f"{PATH_GOLD}/olist_fact_sales/")


job.commit()
