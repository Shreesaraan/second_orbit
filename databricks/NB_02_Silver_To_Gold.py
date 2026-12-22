# Databricks notebook source
from pyspark.sql import functions as F
from pyspark.sql.window import Window

spark.conf.set("spark.sql.session.timeZone", "UTC")
CATALOG = "adb_second_orbit_electronics"
GOLD = "abfss://gold@adls2orbitelec.dfs.core.windows.net"

def silver(name):
    return spark.table(f"{CATALOG}.silver.{name}")

def save_gold(df, table, folder):
    name = f"{CATALOG}.gold.{table}"
    path = f"{GOLD}/{folder}/"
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

# COMMAND ----------
intake = silver("device_intake")
inspection = silver("device_inspection")
orders = silver("work_order")
parts = silver("recovered_part")
prices = silver("material_price")

w = Window.partitionBy("device_id").orderBy(F.col("inspected_at").desc(), F.col("updated_at").desc_nulls_last(), F.col("inspection_id").desc())
latest_inspection = (inspection.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1")
    .select("device_id", "inspected_at", "repairable_flag", "diagnosis_code", "estimated_repair_cost"))
order_metrics = orders.groupBy("device_id").agg(F.countDistinct("work_order_id").alias("work_order_count"))
parts_with_devices = (parts.drop("device_id").join(orders.select("work_order_id", "device_id"), "work_order_id", "inner"))
part_metrics = parts_with_devices.groupBy("device_id").agg(F.count("*").alias("recovered_part_count"), F.sum("weight_kg").alias("total_weight_kg"))

device_summary = (intake.join(latest_inspection, "device_id", "left")
    .join(order_metrics, "device_id", "left").join(part_metrics, "device_id", "left")
    .fillna({"work_order_count": 0, "recovered_part_count": 0, "total_weight_kg": 0})
    .withColumn("received_date", F.to_date("received_at")))
daily_device_metrics = device_summary.groupBy("received_date", "device_type", "condition_code").agg(
    F.count("*").alias("devices_received"),
    F.sum(F.when(F.col("repairable_flag") == True, 1).otherwise(0)).alias("repairable_devices"),
    F.sum("work_order_count").alias("work_order_count"),
    F.sum("recovered_part_count").alias("recovered_part_count"),
    F.sum("total_weight_kg").alias("recovered_weight_kg"))
material_recovery = parts.groupBy("material_code").agg(F.count("*").alias("recovered_part_count"), F.sum("weight_kg").alias("total_weight_kg"))
material_price_trend = prices.select("price_date", "price_timestamp", "metal", "currency", "unit", "price")

# COMMAND ----------
save_gold(device_summary, "device_summary", "operations/device_summary")
save_gold(daily_device_metrics, "daily_device_metrics", "operations/daily_device_metrics")
save_gold(material_recovery, "material_recovery", "materials/material_recovery")
save_gold(material_price_trend, "material_price_trend", "api/material_price_trend")
