# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "43814c3a-e1a3-48dd-a017-d33e7f50456b",
# META       "default_lakehouse_name": "lh_ecommerce",
# META       "default_lakehouse_workspace_id": "9da20902-aede-428b-8b23-1cd7702cbfaa",
# META       "known_lakehouses": [
# META         {
# META           "id": "43814c3a-e1a3-48dd-a017-d33e7f50456b"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

spark = SparkSession.builder.getOrCreate()
spark.conf.set("spark.sql.parquet.vorder.enabled", "true")

orders = spark.read.format("delta").load("Tables/silver_orders")
customers = spark.read.format("delta").load("Tables/silver_customers")
products = spark.read.format("delta").load("Tables/silver_products")

# 1. Continuous Multi-Year Date Dimension (2024-01-01 to 2026-12-31)
dim_date = (
    spark.sql("SELECT explode(sequence(to_date('2024-01-01'), to_date('2026-12-31'), interval 1 day)) AS date_key")
    .withColumn("year", F.year("date_key"))
    .withColumn("quarter", F.quarter("date_key"))
    .withColumn("quarter_label", F.concat(F.lit("Q"), F.quarter("date_key"), F.lit("-"), F.year("date_key")))
    .withColumn("month_num", F.month("date_key"))
    .withColumn("month_name", F.date_format("date_key", "MMMM"))
    .withColumn("month_short", F.date_format("date_key", "MMM"))
    .withColumn("year_month", F.date_format("date_key", "yyyy-MM"))
    .withColumn("year_month_sort", F.year("date_key") * 100 + F.month("date_key"))
    .withColumn("day_of_week", F.dayofweek("date_key"))
)
dim_date.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("dim_date")

# 2. Customer Dimension
unknown_cust = spark.createDataFrame(
    [("UNKNOWN", "Guest Checkout", "Unknown", "Guest")],
    ["customer_id", "customer_name", "region", "tier"]
)
dim_customer = customers.select("customer_id", "customer_name", "region", "tier").unionByName(unknown_cust).dropDuplicates(["customer_id"])
dim_customer.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("dim_customer")

# 3. Product Dimension
dim_product = products.select("product_id", "product_name", "category", "unit_price")
dim_product.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("dim_product")

# 4. Dynamic Row-Level Security (RLS) Mapping Table
rls_rows = [
    ("pbtest1@1ywtfv.onmicrosoft.com", "North America"),
    ("PradeepG@1ywtfv.onmicrosoft.com", "Europe"),
    ("AdeleV@1ywtfv.onmicrosoft.com", "Asia Pacific"),
    ("AlexW@1ywtfv.onmicrosoft.com", "Latin America"),
    ("parasharbhatt@1ywtfv.onmicrosoft.com", "North America"),
    ("parasharbhatt@1ywtfv.onmicrosoft.com", "Europe"),
    ("parasharbhatt@1ywtfv.onmicrosoft.com", "Asia Pacific"),
    ("parasharbhatt@1ywtfv.onmicrosoft.com", "Latin America"),
    ("parasharbhatt@1ywtfv.onmicrosoft.com", "Unknown")
]
dim_region_security = spark.createDataFrame(rls_rows, ["user_email", "region"])
dim_region_security.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("dim_region_security")

# 5. Fact Sales
fact_sales = orders.select(
    "order_id",
    "customer_id",
    "product_id",
    F.to_date("updated_at").alias("date_key"),
    "qty",
    "price",
    "line_total",
    "status"
)
fact_sales.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("fact_sales")

# 6. Pre-Aggregated KPI Tables (CLV & MRR)
completed = fact_sales.filter(F.col("status") == "completed")

agg_customer_ltv = completed.groupBy("customer_id").agg(
    F.countDistinct("order_id").alias("total_orders"),
    F.sum("line_total").alias("clv"),
    F.avg("line_total").alias("aov"),
    F.max("date_key").alias("last_purchase_date")
)
agg_customer_ltv.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("agg_customer_ltv")

mrr_monthly = (
    completed.withColumn("year_month", F.date_format("date_key", "yyyy-MM"))
    .groupBy("year_month")
    .agg(
        F.sum("line_total").alias("mrr"),
        F.countDistinct("customer_id").alias("active_customers"),
        F.countDistinct("order_id").alias("completed_orders")
    )
)
agg_monthly_mrr = mrr_monthly.withColumn("prev_month_mrr", F.lag("mrr").over(Window.orderBy("year_month")))
agg_monthly_mrr.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("agg_monthly_mrr")

# 7. Optimize Gold Delta Tables via Direct OneLake Path
for tbl in ["dim_date", "dim_customer", "dim_product", "dim_region_security", "fact_sales", "agg_customer_ltv", "agg_monthly_mrr"]:
    spark.sql(f"OPTIMIZE delta.`Tables/{tbl}`")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
