# Databricks notebook source
print("Hello Databricks")

# COMMAND ----------

spark.sql("CREATE VOLUME IF NOT EXISTS workspace.default.landing")

import csv, random, os
base = "/Volumes/workspace/default/landing/orders"
os.makedirs(base, exist_ok=True)

def make_file(day_no, day):
    rows = []
    for i in range(1, 21):
        rows.append([day_no*100 + i, day,
                     random.choice(["Ravi", "Priya", "Arun", "Kavi", "Meena"]),
                     random.choice(["Phone", "Laptop", "Mouse", "Keyboard"]),
                     random.randint(1, 3),
                     random.choice([500, 1200, 300, 800])])
    rows.append(rows[0])                                   # duplicate row
    rows.append([None, day, "Test", "Mouse", 1, 300])      # missing order_id
    with open(f"{base}/orders_day{day_no}.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["order_id", "order_date", "customer", "product", "quantity", "amount"])
        w.writerows(rows)

make_file(1, "2026-12-01")
display(dbutils.fs.ls(base))

# COMMAND ----------

from pyspark.sql.functions import current_timestamp, col

landing = "/Volumes/workspace/default/landing/orders"
chk     = "/Volumes/workspace/default/landing/_checkpoints"

(spark.readStream.format("cloudFiles")
  .option("cloudFiles.format", "csv")
  .option("header", "true")
  .option("cloudFiles.schemaLocation", f"{chk}/schema")
  .load(landing)
  .withColumn("ingest_ts", current_timestamp())
  .withColumn("source_file", col("_metadata.file_path"))
  .writeStream
  .option("checkpointLocation", f"{chk}/bronze")
  .trigger(availableNow=True)
  .toTable("workspace.default.bronze_orders"))

# COMMAND ----------

display(spark.table("workspace.default.bronze_orders"))
print(spark.table("workspace.default.bronze_orders").count())

# COMMAND ----------

from pyspark.sql.functions import col, to_date

bronze = spark.table("workspace.default.bronze_orders")

silver = (bronze
    .filter(col("order_id").isNotNull())                  # order_id இல்லாததை நீக்கு
    .withColumn("order_id", col("order_id").cast("int"))  # சரியான data type
    .withColumn("order_date", to_date(col("order_date")))
    .withColumn("quantity", col("quantity").cast("int"))
    .withColumn("amount", col("amount").cast("double"))
    .dropDuplicates(["order_id"])                         # duplicate நீக்கு
    .drop("ingest_ts", "source_file"))                    # audit columns Bronze-லேயே இருக்கட்டும்

silver.write.mode("overwrite").saveAsTable("workspace.default.silver_orders")

# COMMAND ----------

print("Bronze:", spark.table("workspace.default.bronze_orders").count())
print("Silver:", spark.table("workspace.default.silver_orders").count())
display(spark.table("workspace.default.silver_orders"))

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE TABLE workspace.default.gold_daily_sales AS
SELECT order_date,
       COUNT(*)                AS total_orders,
       SUM(quantity)           AS total_items,
       SUM(quantity * amount)  AS total_revenue
FROM workspace.default.silver_orders
GROUP BY order_date
ORDER BY order_date
""")

display(spark.table("workspace.default.gold_daily_sales"))

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE TABLE workspace.default.gold_product_sales AS
SELECT product,
       SUM(quantity)          AS units_sold,
       SUM(quantity * amount) AS revenue
FROM workspace.default.silver_orders
GROUP BY product
ORDER BY revenue DESC
""")

display(spark.table("workspace.default.gold_product_sales"))

# COMMAND ----------

make_file(2, "2026-12-02")
display(dbutils.fs.ls(base))

# COMMAND ----------

display(spark.table("workspace.default.gold_daily_sales"))
print(spark.table("workspace.default.gold_daily_sales").count())

# COMMAND ----------

make_file(2, "2026-12-02")
display(dbutils.fs.ls(base))

# COMMAND ----------

for t in ["bronze_orders", "silver_orders", "gold_daily_sales", "gold_product_sales"]:
    print(t, spark.table(f"workspace.default.{t}").count())

display(spark.table("workspace.default.gold_daily_sales"))

# COMMAND ----------

make_file(2, "2026-12-02")
display(dbutils.fs.ls(base))

# COMMAND ----------

print(spark.table("workspace.default.bronze_orders").count())

# COMMAND ----------

for t in ["bronze_orders", "silver_orders", "gold_daily_sales"]:
    print(t, spark.table(f"workspace.default.{t}").count())

display(spark.table("workspace.default.gold_daily_sales"))

# COMMAND ----------

make_file(2, "2026-12-02")
display(dbutils.fs.ls(base))

# COMMAND ----------

from pyspark.sql.functions import current_timestamp, col, to_date

landing = "/Volumes/workspace/default/landing/orders"
chk     = "/Volumes/workspace/default/landing/_checkpoints"

# 1) Day 2 file
make_file(2, "2026-12-02")
print("Files:", [f.name for f in dbutils.fs.ls(base)])

# 2) Bronze (Auto Loader)
(spark.readStream.format("cloudFiles")
  .option("cloudFiles.format", "csv")
  .option("header", "true")
  .option("cloudFiles.schemaLocation", f"{chk}/schema")
  .load(landing)
  .withColumn("ingest_ts", current_timestamp())
  .withColumn("source_file", col("_metadata.file_path"))
  .writeStream
  .option("checkpointLocation", f"{chk}/bronze")
  .trigger(availableNow=True)
  .toTable("workspace.default.bronze_orders")
  .awaitTermination())

# 3) Silver
silver = (spark.table("workspace.default.bronze_orders")
    .filter(col("order_id").isNotNull())
    .withColumn("order_id", col("order_id").cast("int"))
    .withColumn("order_date", to_date(col("order_date")))
    .withColumn("quantity", col("quantity").cast("int"))
    .withColumn("amount", col("amount").cast("double"))
    .dropDuplicates(["order_id"])
    .drop("ingest_ts", "source_file"))
silver.write.mode("overwrite").saveAsTable("workspace.default.silver_orders")

# 4) Gold
spark.sql("""
CREATE OR REPLACE TABLE workspace.default.gold_daily_sales AS
SELECT order_date, COUNT(*) AS total_orders,
       SUM(quantity) AS total_items,
       SUM(quantity * amount) AS total_revenue
FROM workspace.default.silver_orders
GROUP BY order_date ORDER BY order_date
""")

# 5) Check
for t in ["bronze_orders", "silver_orders", "gold_daily_sales"]:
    print(t, spark.table(f"workspace.default.{t}").count())
display(spark.table("workspace.default.gold_daily_sales"))

# COMMAND ----------

display(spark.sql("DESCRIBE HISTORY workspace.default.silver_orders"))
