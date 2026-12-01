### Cell 1 — Project configuration
# ShopSphere - Bronze Orders Ingestion
# Purpose: Create sample orders, validate them, and write a Bronze Delta table.

from datetime import datetime
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType,
    IntegerType, DoubleType, TimestampType
)

CATALOG = "dbs_dev"
SCHEMA = "bronze"
TABLE = "orders"

TARGET_TABLE = f"{CATALOG}.{SCHEMA}.{TABLE}"

print(f"Target table: {TARGET_TABLE}")


### Cell 2 — Create sample source data
sample_orders = [
    (1001, "C001", "P101", 2, 500.00, "COMPLETED", datetime(2026, 11, 24, 10, 15, 0)),
    (1002, "C002", "P102", 1, 1200.00, "COMPLETED", datetime(2026, 11, 24, 11, 30, 0)),
    (1003, "C003", "P103", 3, 250.00, "PENDING", datetime(2026, 11, 25, 9, 45, 0)),
    (1004, "C001", "P104", 1, 800.00, "COMPLETED", datetime(2026, 11, 25, 14, 20, 0)),
    (1005, "C004", "P105", 2, 150.00, "CANCELLED", datetime(2026, 11, 26, 16, 10, 0)),

    # Duplicate order_id: 1001
    (1001, "C001", "P101", 2, 500.00, "COMPLETED", datetime(2026, 11, 24, 10, 15, 0)),

    # Invalid record: quantity is negative
    (1006, "C005", "P106", -1, 300.00, "COMPLETED", datetime(2026, 11, 27, 8, 0, 0))
]

schema = StructType([
    StructField("order_id", IntegerType(), False),
    StructField("customer_id", StringType(), True),
    StructField("product_id", StringType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("unit_price", DoubleType(), True),
    StructField("order_status", StringType(), True),
    StructField("order_timestamp", TimestampType(), True)
])

source_df = spark.createDataFrame(sample_orders, schema)

display(source_df)


### Cell 3 — Inspect the incoming data
print("Source record count:", source_df.count())

source_df.printSchema()

display(
    source_df.groupBy("order_status")
             .count()
             .orderBy("order_status")
)


### Cell 4 — Apply basic data-quality checks
# Identify records with missing required fields or invalid values.
invalid_df = source_df.filter(
    F.col("order_id").isNull()
    | F.col("customer_id").isNull()
    | F.col("product_id").isNull()
    | F.col("quantity").isNull()
    | (F.col("quantity") <= 0)
    | F.col("unit_price").isNull()
    | (F.col("unit_price") < 0)
    | F.col("order_timestamp").isNull()
)

print("Invalid record count:", invalid_df.count())

display(invalid_df)



### Cell 5 — Clean and enrich the records
# Remove invalid rows.
# Remove duplicate order IDs, keeping one record per order.
clean_df = (
    source_df
    .filter(
        F.col("order_id").isNotNull()
        & F.col("customer_id").isNotNull()
        & F.col("product_id").isNotNull()
        & F.col("quantity").isNotNull()
        & (F.col("quantity") > 0)
        & F.col("unit_price").isNotNull()
        & (F.col("unit_price") >= 0)
        & F.col("order_timestamp").isNotNull()
    )
    .dropDuplicates(["order_id"])
    .withColumn("total_amount", F.col("quantity") * F.col("unit_price"))
    .withColumn("source_system", F.lit("shopsphere"))
    .withColumn("ingested_at", F.current_timestamp())
)

print("Clean record count:", clean_df.count())

display(clean_df)


### Cell 6 — Create the schema and write the Bronze Delta table
# spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")

# (
#     clean_df.write
#     .format("delta")
#     .mode("overwrite")
#     .option("overwriteSchema", "true")
#     .saveAsTable(TARGET_TABLE)
# )

# print(f"Successfully written to {TARGET_TABLE}")
from pyspark.sql import functions as F

# Create Bronze schema
spark.sql(
    f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}"
)

# Preserve all source records without cleaning
raw_bronze_df = (
    source_df
    .withColumn("source_system", F.lit("shopsphere"))
    .withColumn("source_file", F.lit("sample_orders"))
    .withColumn("ingested_at", F.current_timestamp())
)

# Write raw records to Bronze Delta
(
    raw_bronze_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(TARGET_TABLE)
)

print(f"Raw data successfully loaded into {TARGET_TABLE}")


### Cell 7 — Validate the Delta table
bronze_df = spark.table(TARGET_TABLE)

print("Bronze table:", TARGET_TABLE)
print("Bronze record count:", bronze_df.count())

display(
    bronze_df.orderBy("order_id")
)

### Cell 8 — Data Quality Validation
source_count = source_df.count()
invalid_count = invalid_df.count()
clean_count = clean_df.count()
bronze_count = bronze_df.count()

print("========== DATA QUALITY REPORT ==========")

print(f"Source Records  : {source_count}")
print(f"Invalid Records : {invalid_count}")
print(f"Clean Records   : {clean_count}")
print(f"Bronze Records  : {bronze_count}")

assert source_count == 7
assert invalid_count == 1
assert clean_count == 5
assert bronze_count == 7

print("\nAll validations passed!")

# ShopSphere Git integration validation
print("My second notebook modification")
print("Testing Databricks to GitHub synchronization")

print("Notebook update completed successfully!")