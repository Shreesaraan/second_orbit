CREATE TABLE IF NOT EXISTS adb_second_orbit_electronics.gold.daily_device_metrics (
    received_date DATE,
    device_type STRING,
    condition_code STRING,
    devices_received BIGINT,
    repairable_devices BIGINT,
    work_order_count BIGINT,
    recovered_part_count BIGINT,
    recovered_weight_kg DECIMAL(38,6)
)
USING DELTA;

CREATE TABLE IF NOT EXISTS adb_second_orbit_electronics.gold.device_summary (
    device_id STRING,
    batch_id STRING,
    device_type STRING,
    brand STRING,
    model STRING,
    serial_number STRING,
    condition_code STRING,
    collection_site_id STRING,
    received_at TIMESTAMP,
    manifest_created_at TIMESTAMP,
    inspected_at TIMESTAMP,
    repairable_flag BOOLEAN,
    diagnosis_code STRING,
    estimated_repair_cost DECIMAL(10,2),
    work_order_count BIGINT,
    recovered_part_count BIGINT,
    total_weight_kg DECIMAL(28,6),
    received_date DATE
)
USING DELTA;

CREATE TABLE IF NOT EXISTS adb_second_orbit_electronics.gold.material_price_trend (
    price_date DATE,
    price_timestamp TIMESTAMP,
    metal STRING,
    currency STRING,
    unit STRING,
    price DECIMAL(20,8)
)
USING DELTA;

CREATE TABLE IF NOT EXISTS adb_second_orbit_electronics.gold.material_recovery (
    material_code STRING,
    recovered_part_count BIGINT,
    total_weight_kg DECIMAL(28,6)
)
USING DELTA;
