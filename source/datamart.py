# -*- coding: utf-8 -*-
"""
datamart.py
-----------
Script Spark - Couche Gold (PostgreSQL)

Lit depuis Hive (silver), calcule les agregats,
et ecrit les 4 datamarts dans postgres-gold via JDBC.

Usage :
  spark-submit \
    --master spark://spark-master:7077 \
    --conf spark.sql.warehouse.dir=hdfs://namenode:9000/user/hive/warehouse \
    --conf spark.hadoop.hive.metastore.uris=thrift://hive-metastore:9083 \
    --deploy-mode client \
    --executor-cores 2 \
    --total-executor-cores 4 \
    --executor-memory 2g \
    --driver-memory 2g \
    --jars /source/postgresql-42.6.0.jar \
    /source/datamart.py \
    --hive-db   silver \
    --pg-host   postgres-gold \
    --pg-port   5432 \
    --pg-db     gold \
    --pg-user   gold_user \
    --pg-pass   gold_pass \
    --log-path  /opt/pipeline/logs
"""

import os
import sys
import logging
import argparse
import time
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window


# ─────────────────────────────────────────────
# Logger
# ─────────────────────────────────────────────
def setup_logger(log_path):
    Path(log_path).mkdir(parents=True, exist_ok=True)
    log_file = os.path.join(log_path, "datamart.log.txt")
    logger = logging.getLogger("datamart")
    logger.setLevel(logging.INFO)
    fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(message)s", "%Y-%m-%d %H:%M:%S")
    fh = logging.FileHandler(log_file, encoding="utf-8")
    fh.setFormatter(fmt)
    ch = logging.StreamHandler(sys.stdout)
    ch.setFormatter(fmt)
    logger.addHandler(fh)
    logger.addHandler(ch)
    return logger


# ─────────────────────────────────────────────
# Arguments
# ─────────────────────────────────────────────
def parse_args():
    p = argparse.ArgumentParser(description="Datamart - Silver vers Gold PostgreSQL")
    p.add_argument("--hive-db",   default="silver")
    p.add_argument("--pg-host",   default="postgres-gold")
    p.add_argument("--pg-port",   type=int, default=5432)
    p.add_argument("--pg-db",     default="gold")
    p.add_argument("--pg-user",   default="gold_user")
    p.add_argument("--pg-pass",   default="gold_pass")
    p.add_argument("--datamart",  default="all",
                   help="dm_carrier | dm_route | dm_airport | dm_delay | all")
    p.add_argument("--log-path",  default="/opt/pipeline/logs")
    return p.parse_args()


# ─────────────────────────────────────────────
# SparkSession avec Hive
# ─────────────────────────────────────────────
def create_spark():
    return (
        SparkSession.builder
        .appName("datamart")
        .config("spark.sql.warehouse.dir", "hdfs://namenode:9000/user/hive/warehouse")
        .config("spark.hadoop.hive.metastore.uris", "thrift://hive-metastore:9083")
        .config("spark.sql.adaptive.enabled", "true")
        .enableHiveSupport()
        .getOrCreate()
    )


# ─────────────────────────────────────────────
# Ecriture JDBC vers postgres-gold
# ─────────────────────────────────────────────
def write_jdbc(df, table_name, args, log, mode="overwrite"):
    jdbc_url = f"jdbc:postgresql://{args.pg_host}:{args.pg_port}/{args.pg_db}"
    props = {
        "user":     args.pg_user,
        "password": args.pg_pass,
        "driver":   "org.postgresql.Driver"
    }
    log.info(f"Ecriture JDBC → {args.pg_host}:{args.pg_port}/{args.pg_db}.{table_name}")
    count = df.count()
    (
        df.write
        .mode(mode)
        .jdbc(url=jdbc_url, table=table_name, properties=props)
    )
    log.info(f"Table {table_name} ecrite : {count:,} lignes")
    return count


# ─────────────────────────────────────────────
# Lecture Silver depuis Hive
# ─────────────────────────────────────────────
def read_silver(spark, args, log):
    log.info("Lecture silver_flights_enriched depuis Hive...")
    spark.sql(f"USE {args.hive_db}")

    df = spark.sql("SELECT * FROM silver_flights_enriched")

    # Deduplication : garder une seule compagnie par vol
    # (doublons dus a la jointure sur le code IATA partage par plusieurs compagnies)
    df = df.dropDuplicates(["year", "month", "day_of_month", "unique_carrier",
                             "flight_number", "origin", "dest"])

    df.cache()
    count = df.count()
    log.info(f"Lignes apres deduplication : {count:,}")
    time.sleep(120)  # pause pour Spark UI
    return df


# ─────────────────────────────────────────────
# DM1 : dm_carrier_performance
# Performances mensuelles par compagnie
# ─────────────────────────────────────────────
def build_dm_carrier(df, args, log):
    log.info("=" * 60)
    log.info("DATAMART 1 - dm_carrier_performance")
    log.info("=" * 60)

    # Window pour classement ponctualite par mois
    w_rank = Window.partitionBy("year_month").orderBy(F.col("avg_arr_delay").asc())

    dm = df.groupBy("unique_carrier", "airline_name", "year_month").agg(
        F.count("*").alias("total_flights"),
        F.sum(F.when(F.col("cancelled") == 1, 1).otherwise(0)).alias("cancelled_flights"),
        F.round(F.avg(F.col("departure_delay")), 3).alias("avg_dep_delay_min"),
        F.round(F.avg(F.col("arrival_delay")), 3).alias("avg_arr_delay_min"),
        F.round(
            F.sum(F.when(F.col("arrival_delay") <= 15, 1).otherwise(0)) * 100.0 / F.count("*"), 3
        ).alias("pct_on_time"),
        F.round(F.sum(F.col("distance")), 0).cast("long").alias("total_distance_miles")
    ) \
    .withColumn("cancellation_rate",
        F.round(F.col("cancelled_flights") * 100.0 / F.col("total_flights"), 3)) \
    .withColumnRenamed("avg_arr_delay_min", "avg_arr_delay") \
    .withColumn("punctuality_rank", F.rank().over(w_rank)) \
    .withColumnRenamed("avg_arr_delay", "avg_arr_delay_min") \
    .select(
        "unique_carrier", "airline_name", "year_month",
        "total_flights", "cancelled_flights", "cancellation_rate",
        "avg_dep_delay_min", "avg_arr_delay_min", "pct_on_time",
        "total_distance_miles", "punctuality_rank"
    )

    dm.show(5)
    return write_jdbc(dm, "dm_carrier_performance", args, log)


# ─────────────────────────────────────────────
# DM2 : dm_route_traffic
# Trafic et performances par route
# ─────────────────────────────────────────────
def build_dm_route(df, args, log):
    log.info("=" * 60)
    log.info("DATAMART 2 - dm_route_traffic")
    log.info("=" * 60)

    # Window pour classement des routes par volume
    w_rank = Window.partitionBy("year_month").orderBy(F.col("total_flights").desc())

    dm = df.groupBy(
        "origin", "dest",
        "origin_city", "dest_city",
        "year_month"
    ).agg(
        F.count("*").alias("total_flights"),
        F.round(F.avg(F.col("distance")), 2).alias("avg_distance_miles"),
        F.round(F.avg(F.col("arrival_delay")), 3).alias("avg_arr_delay_min"),
        F.round(F.avg(F.col("air_time")), 3).alias("avg_air_time_min")
    ) \
    .withColumn("traffic_rank", F.rank().over(w_rank)) \
    .select(
        F.col("origin").alias("origin_code"),
        F.col("dest").alias("dest_code"),
        "origin_city", "dest_city", "year_month",
        "total_flights", "avg_distance_miles",
        "avg_arr_delay_min", "avg_air_time_min", "traffic_rank"
    )

    dm.show(5)
    return write_jdbc(dm, "dm_route_traffic", args, log)


# ─────────────────────────────────────────────
# DM3 : dm_airport_activity
# Activite par aeroport
# ─────────────────────────────────────────────
def build_dm_airport(df, args, log):
    log.info("=" * 60)
    log.info("DATAMART 3 - dm_airport_activity")
    log.info("=" * 60)

    # Departures
    dep = df.groupBy(
        F.col("origin").alias("airport_code"),
        F.col("origin_airport_name").alias("airport_name"),
        F.col("origin_city").alias("city"),
        F.col("origin_country").alias("country"),
        "year_month"
    ).agg(
        F.count("*").alias("departures"),
        F.round(F.avg("departure_delay"), 3).alias("avg_dep_delay_min"),
        F.sum(F.when(F.col("cancelled") == 1, 1).otherwise(0)).alias("dep_cancellations")
    )

    # Arrivals
    arr = df.groupBy(
        F.col("dest").alias("airport_code"),
        "year_month"
    ).agg(
        F.count("*").alias("arrivals"),
        F.round(F.avg("arrival_delay"), 3).alias("avg_arr_delay_min")
    )

    # Window pour classement par volume
    w_rank = Window.partitionBy("year_month").orderBy(F.col("total_movements").desc())

    dm = dep.join(arr, on=["airport_code", "year_month"], how="left") \
        .withColumn("arrivals", F.coalesce(F.col("arrivals"), F.lit(0))) \
        .withColumn("total_movements", F.col("departures") + F.col("arrivals")) \
        .withColumn("hub_rank", F.dense_rank().over(w_rank)) \
        .select(
            "airport_code", "airport_name", "city", "country", "year_month",
            "departures", "arrivals", "total_movements",
            "avg_dep_delay_min", "avg_arr_delay_min",
            F.col("dep_cancellations").alias("cancellations"),
            "hub_rank"
        )

    dm.show(5)
    return write_jdbc(dm, "dm_airport_activity", args, log)


# ─────────────────────────────────────────────
# DM4 : dm_delay_analysis
# Analyse temporelle des retards
# ─────────────────────────────────────────────
def build_dm_delay(df, args, log):
    log.info("=" * 60)
    log.info("DATAMART 4 - dm_delay_analysis")
    log.info("=" * 60)

    # Convertir day_of_week string en int avec when()
    df = df.withColumn("day_of_week_int",
        F.when(F.col("day_of_week") == "Monday",    1)
         .when(F.col("day_of_week") == "Tuesday",   2)
         .when(F.col("day_of_week") == "Wednesday", 3)
         .when(F.col("day_of_week") == "Thursday",  4)
         .when(F.col("day_of_week") == "Friday",    5)
         .when(F.col("day_of_week") == "Saturday",  6)
         .when(F.col("day_of_week") == "Sunday",    7)
         .otherwise(0).cast("int")
    )

    # Window pour classement par retard
    w_rank = Window.partitionBy("year_month").orderBy(F.col("avg_arr_delay_min").desc())

    dm = df.groupBy(
        "year_month", "day_of_week_int", "dep_hour_slot", "unique_carrier"
    ).agg(
        F.round(F.avg("departure_delay"), 3).alias("avg_dep_delay_min"),
        F.round(F.avg("arrival_delay"), 3).alias("avg_arr_delay_min"),
        F.round(
            F.sum(F.when(F.col("arrival_delay") > 15, 1).otherwise(0)) * 100.0 / F.count("*"), 3
        ).alias("pct_delayed"),
        F.count("*").alias("total_flights")
    ) \
    .withColumn("delay_trend_rank", F.rank().over(w_rank)) \
    .select(
        "year_month",
        F.col("day_of_week_int").alias("day_of_week"),
        "dep_hour_slot",
        F.col("unique_carrier").alias("carrier_code"),
        "avg_dep_delay_min", "avg_arr_delay_min",
        "pct_delayed", "total_flights", "delay_trend_rank"
    )

    dm.show(5)
    return write_jdbc(dm, "dm_delay_analysis", args, log)


# ─────────────────────────────────────────────
# Main
# ─────────────────────────────────────────────
def main():
    args  = parse_args()
    log   = setup_logger(args.log_path)
    spark = create_spark()
    spark.sparkContext.setLogLevel("WARN")

    t0 = time.time()
    log.info("=" * 60)
    log.info("DEMARRAGE datamart.py")
    log.info(f"Hive DB  : {args.hive_db}")
    log.info(f"Gold DB  : {args.pg_host}:{args.pg_port}/{args.pg_db}")
    log.info(f"Datamart : {args.datamart}")
    log.info("=" * 60)

    # Lecture Silver
    df = read_silver(spark, args, log)

    results = {}
    dm = args.datamart.lower()

    if dm in ("dm_carrier", "all"):
        results["dm_carrier_performance"] = build_dm_carrier(df, args, log)

    if dm in ("dm_route", "all"):
        results["dm_route_traffic"] = build_dm_route(df, args, log)

    if dm in ("dm_airport", "all"):
        results["dm_airport_activity"] = build_dm_airport(df, args, log)

    if dm in ("dm_delay", "all"):
        results["dm_delay_analysis"] = build_dm_delay(df, args, log)

    log.info("=" * 60)
    log.info("RESUME DATAMART")
    for name, count in results.items():
        log.info(f"  {name:30s} → {count:>8,} lignes")
    log.info(f"Duree totale : {time.time() - t0:.1f}s")
    log.info("=" * 60)

    spark.stop()


if __name__ == "__main__":
    main()
