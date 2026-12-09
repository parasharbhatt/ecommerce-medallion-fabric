# Fabric Notebook Source
# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   }
# META }

# CELL ********************

from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()

spark.sql("""
CREATE TABLE IF NOT EXISTS pipeline_watermark (
    table_name STRING,
    last_processed_timestamp TIMESTAMP
) USING DELTA
""")

spark.sql("""
CREATE TABLE IF NOT EXISTS pipeline_audit_log (
    run_timestamp TIMESTAMP,
    pipeline_name STRING,
    status STRING,
    details STRING
) USING DELTA
""")

# Seed initial baseline watermarks if table is empty
if spark.table("pipeline_watermark").count() == 0:
    spark.sql("""
    INSERT INTO pipeline_watermark VALUES
        ('orders', TIMESTAMP('2020-01-01 00:00:00')),
        ('customers', TIMESTAMP('2020-01-01 00:00:00')),
        ('products', TIMESTAMP('2020-01-01 00:00:00')),
        ('clickstream', TIMESTAMP('2020-01-01 00:00:00'))
    """)

spark.table("pipeline_watermark").show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
