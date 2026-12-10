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

if spark.table("pipeline_watermark").count() == 0:
    spark.sql("""
    INSERT INTO pipeline_watermark VALUES
        ('orders', TIMESTAMP('2020-01-01 00:00:00')),
        ('customers', TIMESTAMP('2020-01-01 00:00:00')),
        ('products', TIMESTAMP('2020-01-01 00:00:00')),
        ('clickstream', TIMESTAMP('2020-01-01 00:00:00'))
    """)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
