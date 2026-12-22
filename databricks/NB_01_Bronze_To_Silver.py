# Databricks notebook source
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import StringType

spark.conf.set("spark.sql.session.timeZone", "UTC")
CATALOG = "adb_second_orbit_electronics"
ROOT = "adls2orbitelec.dfs.core.windows.net"
BRONZE = f"abfss://bronze@{ROOT}"
SILVER = f"abfss://silver@{ROOT}"
QUARANTINE = f"abfss://quarantine@{ROOT}"

# COMMAND ----------
def trim_strings(df):
    return df.select(*[
        F.trim(F.col(f"`{field.name}`")).alias(field.name)
        if isinstance(field.dataType, StringType) else F.col(f"`{field.name}`")
        for field in df.schema.fields
    ])

def cast_field(df, name, dtype):
    return df.withColumn(name, F.expr(f"try_cast(`{name}` as {dtype})"))

def present(name):
    return F.col(name).isNotNull() & (F.length(F.col(name).cast("string")) > 0)

def split(df, condition):
    condition = F.coalesce(condition, F.lit(False))
    return df.filter(condition), df.filter(~condition)

def latest(df, keys, timestamp=None):
    df = df.dropDuplicates()
    if timestamp:
        conflicts = df.groupBy(*(keys + [timestamp])).count().filter("count > 1")
        if conflicts.limit(1).count():
            raise ValueError(f"Conflicting records for {keys} at the same {timestamp}")
        w = Window.partitionBy(*keys).orderBy(F.col(timestamp).desc_nulls_last())
        return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")
    if df.groupBy(*keys).count().filter("count > 1").limit(1).count():
        raise ValueError(f"Conflicting records for {keys}")
    return df

def save_table(df, table, folder):
    name = f"{CATALOG}.silver.{table}"
    path = f"{SILVER}/{folder}/"
    if not df.limit(1).count():
        raise ValueError(f"Empty result for {name}; no write performed")
    if spark.catalog.tableExists(name):
        target = spark.table(name)
        if set(target.columns) != set(df.columns):
            raise ValueError(f"Column names changed for {name}")
        df.select(*target.columns).write.format("delta").mode("overwrite").insertInto(name, overwrite=True)
    else:
        df.write.format("delta").mode("errorifexists").save(path)
        spark.sql(f"CREATE TABLE {name} USING DELTA LOCATION '{path}'")
    print(f"Saved {name}")

def quarantine(df, name):
    if df.limit(1).count():
        # Each run reads all retained Bronze snapshots. Replace this dataset's rejects.
        df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(f"{QUARANTINE}/validation/{name}/")

# COMMAND ----------
intake_raw = spark.read.option("header", "true").option("recursiveFileLookup", "true").csv(f"{BRONZE}/intake/device-intake/")
intake_clean = trim_strings(intake_raw)
for col in ["received_at", "manifest_created_at"]:
    intake_clean = cast_field(intake_clean, col, "timestamp")
intake_ok, intake_bad = split(intake_clean, present("device_id") & present("batch_id") & F.col("received_at").isNotNull() & F.col("manifest_created_at").isNotNull())
intake = latest(intake_ok, ["device_id"], "manifest_created_at")
quarantine(intake_bad, "device_intake")
save_table(intake, "device_intake", "intake/device-intake")

# COMMAND ----------
inspection_raw = spark.read.parquet(f"{BRONZE}/sql/device_inspection/").drop("load_date")
inspection_clean = trim_strings(inspection_raw)
for col, dtype in [("inspected_at", "timestamp"), ("updated_at", "timestamp"), ("repairable_flag", "boolean"), ("estimated_repair_cost", "decimal(10,2)")]:
    inspection_clean = cast_field(inspection_clean, col, dtype)
inspection_ok, inspection_bad = split(inspection_clean, present("inspection_id") & present("device_id") & F.col("inspected_at").isNotNull())
inspection = latest(inspection_ok, ["inspection_id"], "updated_at")
quarantine(inspection_bad, "device_inspection")
save_table(inspection, "device_inspection", "sql/device_inspection")

# COMMAND ----------
orders_raw = spark.read.parquet(f"{BRONZE}/sql/work_order/").drop("load_date")
orders_clean = trim_strings(orders_raw)
for col in ["opened_at", "completed_at", "updated_at"]:
    orders_clean = cast_field(orders_clean, col, "timestamp")
orders_clean = cast_field(orders_clean, "repair_cost", "decimal(10,2)")
orders_ok, orders_bad = split(orders_clean, present("work_order_id") & present("device_id"))
orders = latest(orders_ok, ["work_order_id"], "updated_at")
quarantine(orders_bad, "work_order")
save_table(orders, "work_order", "sql/work_order")

# COMMAND ----------
parts_raw = spark.read.parquet(f"{BRONZE}/sql/recovered_part/").drop("load_date")
parts_clean = trim_strings(parts_raw).withColumn("material_code", F.upper("material_code"))
for col in ["recovered_at", "updated_at"]:
    parts_clean = cast_field(parts_clean, col, "timestamp")
parts_clean = cast_field(parts_clean, "weight_kg", "decimal(18,6)")
parts_ok, parts_bad = split(parts_clean, present("recovered_part_id") & present("work_order_id") & present("material_code") & (F.col("weight_kg") > 0))
parts = latest(parts_ok, ["recovered_part_id"], "updated_at")
valid_orders = orders.select("work_order_id", "device_id").distinct()
parts_bad = parts_bad.unionByName(parts.join(valid_orders, ["work_order_id", "device_id"], "left_anti"))
parts = parts.join(valid_orders, ["work_order_id", "device_id"], "left_semi")
quarantine(parts_bad, "recovered_part")
save_table(parts, "recovered_part", "sql/recovered_part")

# COMMAND ----------
metals = spark.read.option("multiLine", "true").json(f"{BRONZE}/api/metals_dev/")
supported = ["gold", "silver", "platinum", "palladium", "copper", "aluminum", "lead", "nickel", "zinc"]
available = set(metals.schema["metals"].dataType.fieldNames())
names = [m for m in supported if m in available]
if not names:
    raise ValueError("No supported metal fields in the stored JSON")
prices = (metals.filter(F.col("status") == "success")
    .select(F.expr("try_cast(timestamps.metal as timestamp)").alias("price_timestamp"), "currency", "unit",
        F.explode(F.array(*[F.struct(F.lit(m).alias("metal"), F.col("metals").getField(m).cast("decimal(20,8)").alias("price")) for m in names])).alias("rate"))
    .select("price_timestamp", "currency", "unit", "rate.*")
    .filter(F.col("price_timestamp").isNotNull() & (F.col("price") > 0) & present("currency") & present("unit"))
    .withColumn("price_date", F.to_date("price_timestamp")))
prices = latest(prices, ["price_timestamp", "metal", "currency", "unit"])
save_table(prices, "material_price", "api/material_price")
