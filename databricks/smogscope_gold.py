# Databricks notebook source
# MAGIC %md
# MAGIC # SmogScope: Delta gold tables (Databricks Free Edition)
# MAGIC
# MAGIC This notebook is the Databricks part of SmogScope. AWS does the heavy lifting every night and
# MAGIC writes a curated Parquet snapshot (one row per city per day). Once a week we bring that snapshot
# MAGIC into Databricks, store it as Delta tables and run the lag analysis that needs window functions
# MAGIC over several days.
# MAGIC
# MAGIC **Layers in Databricks**
# MAGIC * `curated_drop` volume: the Parquet snapshot exactly as AWS produced it (bronze)
# MAGIC * `city_daily` Delta table: typed and de-duplicated (silver)
# MAGIC * `gold_monthly`, `gold_wind_lag`, `gold_smog_season`: business tables for the dashboard (gold)
# MAGIC
# MAGIC **How the snapshot gets here:** Free Edition only allows outbound traffic to a short list of
# MAGIC domains, so either paste a presigned S3 link into the `source_url` widget (made with
# MAGIC `aws s3 presign`, see the README) or upload the Parquet file into the volume.

# COMMAND ----------

dbutils.widgets.text("source_url", "", "Presigned S3 URL of the curated Parquet file (optional)")
dbutils.widgets.text("catalog", "workspace", "Catalog")
catalog = dbutils.widgets.get("catalog")
source_url = dbutils.widgets.get("source_url").strip()

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.smogscope")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.smogscope.curated_drop")
volume = f"/Volumes/{catalog}/smogscope/curated_drop"
print("volume:", volume)

# COMMAND ----------

# Bronze: land the file in the volume untouched.
import datetime as dt
import os
import urllib.request

if source_url:
    target = f"{volume}/city_daily_{dt.date.today():%Y%m%d}.parquet"
    with urllib.request.urlopen(source_url, timeout=60) as r, open(target, "wb") as f:
        f.write(r.read())
    print("downloaded to", target, os.path.getsize(target), "bytes")

files = sorted(f for f in os.listdir(volume) if f.endswith(".parquet") or f.startswith("part-") or f[:8].isdigit())
print("files in volume:", files)
assert files, "No Parquet file in the volume yet. Paste a presigned URL or upload the file."

# COMMAND ----------

# Silver: newest file only, typed, one row per city per day, saved as Delta.
from pyspark.sql import functions as F, Window

latest = f"{volume}/{files[-1]}"
raw = spark.read.parquet(latest)
print("rows in snapshot:", raw.count())

silver = (raw
          .withColumn("obs_date", F.to_date("obs_date"))
          .withColumn("loaded_from", F.lit(files[-1]))
          .withColumn("loaded_at", F.current_timestamp())
          .dropDuplicates(["city", "obs_date"]))

silver.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
      .saveAsTable(f"{catalog}.smogscope.city_daily")

# checks that prove the load is right
s = spark.table(f"{catalog}.smogscope.city_daily")
dups = s.groupBy("city", "obs_date").count().filter("count > 1").count()
nulls = s.filter("city IS NULL OR obs_date IS NULL").count()
print(f"silver rows {s.count()}, duplicate keys {dups}, null keys {nulls}")
assert dups == 0 and nulls == 0

# COMMAND ----------

# Gold 1: monthly picture per city.
good = s.filter("NOT low_coverage")
gold_monthly = (good.groupBy("city", F.date_trunc("month", "obs_date").cast("date").alias("month"))
                .agg(F.count("*").alias("days"),
                     F.round(F.avg("pm25_avg"), 1).alias("avg_pm25"),
                     F.round(F.max("pm25_avg"), 1).alias("worst_day_pm25"),
                     F.sum(F.when(F.col("pm25_avg") > 15, 1).otherwise(0)).alias("days_over_who"),
                     F.round(F.avg("wind_knots"), 1).alias("avg_wind_knots"),
                     F.round(F.avg("temp_c"), 1).alias("avg_temp_c")))
gold_monthly.write.format("delta").mode("overwrite").saveAsTable(f"{catalog}.smogscope.gold_monthly")
display(gold_monthly.orderBy("month", "city"))

# COMMAND ----------

# Gold 2: how strongly does wind on day t line up with PM2.5 on day t+k (k = 0..3)?
w = Window.partitionBy("city").orderBy("obs_date")
lagged = good.select("city", "obs_date", "wind_knots", "temp_c", "pm25_avg")
rows = []
for k in range(0, 4):
    t = (lagged.withColumn("pm25_ahead", F.lead("pm25_avg", k).over(w))
               .withColumn("date_ahead", F.lead("obs_date", k).over(w))
               .filter(F.datediff("date_ahead", "obs_date") == k))
    for r in t.groupBy("city").agg(F.corr("wind_knots", "pm25_ahead").alias("corr_wind"),
                                   F.corr("temp_c", "pm25_ahead").alias("corr_temp"),
                                   F.count("*").alias("pairs")).collect():
        rows.append((r.city, k, r.pairs, round(r.corr_wind or 0.0, 3), round(r.corr_temp or 0.0, 3)))
gold_lag = spark.createDataFrame(rows, "city string, days_ahead int, pairs long, corr_wind double, corr_temp double")
gold_lag.write.format("delta").mode("overwrite").saveAsTable(f"{catalog}.smogscope.gold_wind_lag")
display(gold_lag.orderBy("city", "days_ahead"))

# COMMAND ----------

# Gold 3: smog season summary (Nov to Jan), calm vs windy days.
season = (good.filter(F.month("obs_date").isin(11, 12, 1))
          .withColumn("season", F.when(F.month("obs_date") == 1, F.year("obs_date") - 1).otherwise(F.year("obs_date")))
          .withColumn("wind_band", F.when(F.col("wind_knots") < 3, "calm").when(F.col("wind_knots") < 7, "light").otherwise("windy"))
          .groupBy("city", "season", "wind_band")
          .agg(F.count("*").alias("days"), F.round(F.avg("pm25_avg"), 1).alias("avg_pm25")))
season.write.format("delta").mode("overwrite").saveAsTable(f"{catalog}.smogscope.gold_smog_season")
display(season.orderBy("city", "season", "wind_band"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Delta features used in the demo
# MAGIC Every weekly load is a new version of the table, so we can show what changed and go back in time.

# COMMAND ----------

display(spark.sql(f"DESCRIBE HISTORY {catalog}.smogscope.city_daily").select("version", "timestamp", "operation", "operationMetrics"))

# COMMAND ----------

# time travel: row count of the very first version next to the current one
display(spark.sql(f"""
  SELECT 'version 0' AS version, count(*) AS rows FROM {catalog}.smogscope.city_daily VERSION AS OF 0
  UNION ALL
  SELECT 'current', count(*) FROM {catalog}.smogscope.city_daily
"""))
