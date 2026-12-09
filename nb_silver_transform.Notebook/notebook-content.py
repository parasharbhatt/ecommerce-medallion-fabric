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
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DecimalType, TimestampType
from delta.tables import DeltaTable

spark = SparkSession.builder.getOrCreate()

def get_watermark(table_name):
    row = spark.sql(f"SELECT last_processed_timestamp FROM pipeline_watermark WHERE table_name = '{table_name}'").collect()
    return row[0][0] if row else "2020-01-01 00:00:00"

def update_watermark(table_name, new_ts):
    if new_ts is not None:
        spark.sql(f"""
        UPDATE pipeline_watermark
        SET last_processed_timestamp = TIMESTAMP('{new_ts}')
        WHERE table_name = '{table_name}' AND TIMESTAMP('{new_ts}') > last_processed_timestamp
        """)

def upsert_delta(df, target_table, key_col):
    target_path = f"Tables/{target_table}"
    if DeltaTable.isDeltaTable(spark, target_path):
        DeltaTable.forPath(spark, target_path).alias("t").merge(
            df.alias("s"), f"t.{key_col} = s.{key_col}"
        ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
    else:
        df.write.format("delta").mode("overwrite").save(target_path)

# ==========================================
# 1. ORDERS (Incremental via Watermark)
# ==========================================
wm_orders = get_watermark("orders")
orders_schema = StructType([
    StructField("order_id", StringType(), False),
    StructField("customer_id", StringType(), True),
    StructField("product_id", StringType(), True),
    StructField("qty", IntegerType(), True),
    StructField("price", DecimalType(10, 2), True),
    StructField("status", StringType(), True),
    StructField("updated_at", TimestampType(), True)
])

df_orders_inc = (
    spark.read.format("csv").option("header", "true").schema(orders_schema).load("Files/raw/orders/*.csv")
    .filter((F.col("order_id").isNotNull()) & (F.col("updated_at") > F.lit(wm_orders)))
    .fillna({"customer_id": "UNKNOWN", "qty": 0, "price": 0.00})
    .withColumn("rn", F.row_number().over(Window.partitionBy("order_id").orderBy(F.col("updated_at").desc())))
    .filter(F.col("rn") == 1).drop("rn")
    .withColumn("line_total", (F.col("qty") * F.col("price")).cast("decimal(12,2)"))
)

if df_orders_inc.count() > 0:
    upsert_delta(df_orders_inc, "silver_orders", "order_id")
    max_orders_ts = df_orders_inc.agg(F.max("updated_at")).collect()[0][0]
    update_watermark("orders", max_orders_ts)

# ==========================================
# 2. CUSTOMERS (Incremental via Watermark)
# ==========================================
wm_cust = get_watermark("customers")
cust_schema = StructType([
    StructField("customer_id", StringType(), False),
    StructField("customer_name", StringType(), True),
    StructField("region", StringType(), True),
    StructField("tier", StringType(), True),
    StructField("updated_at", TimestampType(), True)
])

df_cust_inc = (
    spark.read.format("csv").option("header", "true").schema(cust_schema).load("Files/raw/customers/*.csv")
    .filter((F.col("customer_id").isNotNull()) & (F.col("updated_at") > F.lit(wm_cust)))
    .withColumn("rn", F.row_number().over(Window.partitionBy("customer_id").orderBy(F.col("updated_at").desc())))
    .filter(F.col("rn") == 1).drop("rn")
)

if df_cust_inc.count() > 0:
    upsert_delta(df_cust_inc, "silver_customers", "customer_id")
    max_cust_ts = df_cust_inc.agg(F.max("updated_at")).collect()[0][0]
    update_watermark("customers", max_cust_ts)

# ==========================================
# 3. PRODUCTS (Incremental via Watermark)
# ==========================================
wm_prod = get_watermark("products")
prod_schema = StructType([
    StructField("product_id", StringType(), False),
    StructField("product_name", StringType(), True),
    StructField("category", StringType(), True),
    StructField("unit_price", DecimalType(10, 2), True),
    StructField("updated_at", TimestampType(), True)
])

df_prod_inc = (
    spark.read.format("csv").option("header", "true").schema(prod_schema).load("Files/raw/products/*.csv")
    .filter((F.col("product_id").isNotNull()) & (F.col("updated_at") > F.lit(wm_prod)))
    .withColumn("rn", F.row_number().over(Window.partitionBy("product_id").orderBy(F.col("updated_at").desc())))
    .filter(F.col("rn") == 1).drop("rn")
)

if df_prod_inc.count() > 0:
    upsert_delta(df_prod_inc, "silver_products", "product_id")
    max_prod_ts = df_prod_inc.agg(F.max("updated_at")).collect()[0][0]
    update_watermark("products", max_prod_ts)

# ==========================================
# 4. CLICKSTREAM (Incremental via Watermark)
# ==========================================
wm_click = get_watermark("clickstream")
click_schema = StructType([
    StructField("session_id", StringType(), False),
    StructField("customer_id", StringType(), True),
    StructField("event", StringType(), True),
    StructField("device", StringType(), True),
    StructField("updated_at", TimestampType(), True)
])

df_click_inc = (
    spark.read.format("json").schema(click_schema).load("Files/raw/clickstream/*.json")
    .filter((F.col("session_id").isNotNull()) & (F.col("updated_at") > F.lit(wm_click)))
    .dropDuplicates(["session_id", "event", "updated_at"])
)

if df_click_inc.count() > 0:
    df_click_inc.write.format("delta").mode("append").save("Tables/silver_clickstream")
    max_click_ts = df_click_inc.agg(F.max("updated_at")).collect()[0][0]
    update_watermark("clickstream", max_click_ts)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
