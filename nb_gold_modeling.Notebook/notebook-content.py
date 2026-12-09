# Fabric Notebook Source
# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   }
# META }

# CELL ********************

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window

spark = SparkSession.builder.getOrCreate()

# Enable V-Order compression for Direct Lake Power BI performance
spark.conf.set("spark.sql.parquet.vorder.enabled", "true")

orders = spark.read.format("delta").load("Tables/silver_orders")
customers = spark.read.format("delta").load("Tables/silver_customers")
products = spark.read.format("delta").load("Tables/silver_products")

# ==========================================
# 1. CONTINUOUS MULTI-YEAR DATE DIMENSION (2024-01-01 to 2026-12-31)
# ==========================================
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
dim_date.write.format("delta").mode("overwrite").save("Tables/dim_date")

# ==========================================
# 2. CUSTOMER DIMENSION (With Guest Checkout Member)
# ==========================================
unknown_cust = spark.createDataFrame(
    [("UNKNOWN", "Guest Checkout", "Unknown", "Guest")],
    ["customer_id", "customer_name", "region", "tier"]
)
dim_customer = customers.select("customer_id", "customer_name", "region", "tier").unionByName(unknown_cust).dropDuplicates(["customer_id"])
dim_customer.write.format("delta").mode("overwrite").save("Tables/dim_customer")

# ==========================================
# 3. PRODUCT DIMENSION
# ==========================================
dim_product = products.select("product_id", "product_name", "category", "unit_price")
dim_product.write.format("delta").mode("overwrite").save("Tables/dim_product")

# ==========================================
# 4. DYNAMIC ROW-LEVEL SECURITY (RLS) MAPPING TABLE
# ==========================================
# Replace sample emails below with your actual Fabric Trial user emails to test live RLS
rls_rows = [
    ("na_manager@contoso.com", "North America"),
    ("eu_manager@contoso.com", "Europe"),
    ("apac_manager@contoso.com", "Asia Pacific"),
    ("latam_manager@contoso.com", "Latin America"),
    # Global Admin mapped to all regions:
    ("admin@contoso.com", "North America"),
    ("admin@contoso.com", "Europe"),
    ("admin@contoso.com", "Asia Pacific"),
    ("admin@contoso.com", "Latin America"),
    ("admin@contoso.com", "Unknown")
]
dim_region_security = spark.createDataFrame(rls_rows, ["user_email", "region"])
dim_region_security.write.format("delta").mode("overwrite").save("Tables/dim_region_security")

# ==========================================
# 5. FACT SALES TABLE
# ==========================================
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
fact_sales.write.format("delta").mode("overwrite").save("Tables/fact_sales")

# ==========================================
# 6. PRE-AGGREGATED KPI TABLES (CLV & MRR)
# ==========================================
completed = fact_sales.filter(F.col("status") == "completed")

agg_customer_ltv = completed.groupBy("customer_id").agg(
    F.countDistinct("order_id").alias("total_orders"),
    F.sum("line_total").alias("clv"),
    F.avg("line_total").alias("aov"),
    F.max("date_key").alias("last_purchase_date")
)
agg_customer_ltv.write.format("delta").mode("overwrite").save("Tables/agg_customer_ltv")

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
agg_monthly_mrr.write.format("delta").mode("overwrite").save("Tables/agg_monthly_mrr")

# ==========================================
# 7. OPTIMIZE GOLD DELTA TABLES
# ==========================================
for tbl in ["dim_date", "dim_customer", "dim_product", "dim_region_security", "fact_sales", "agg_customer_ltv", "agg_monthly_mrr"]:
    spark.sql(f"OPTIMIZE {tbl}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
