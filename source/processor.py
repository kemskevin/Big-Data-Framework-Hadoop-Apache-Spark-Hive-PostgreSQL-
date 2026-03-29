# -*- coding: utf-8 -*-
"""
processor.py
------------
Script Spark - Couche Silver (Hive)

Lit depuis HDFS /data/raw/, applique :
  - 6 regles de validation
  - Nettoyage et typage
  - LEFT JOIN flights x airports x companies
  - 3 window functions
  - persist() / cache()
  - Ecriture dans Hive (tables externes Parquet)

Usage :
  spark-submit \
    --master spark://spark-master:7077 \
    --deploy-mode client \
    --executor-cores 2 \
    --total-executor-cores 4 \
    --jars /source/postgresql-42.6.0.jar \
    /source/processor.py \
    --hdfs-raw    hdfs://namenode:9000/data/raw \
    --hdfs-silver hdfs://namenode:9000/data/silver \
    --hive-db     silver \
    --log-path    /opt/pipeline/logs
"""

import os
import sys
import logging
import argparse
import time
from datetime import date
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.storagelevel import StorageLevel


# ─────────────────────────────────────────────
# Logger
# ─────────────────────────────────────────────
def setup_logger(log_path):
    Path(log_path).mkdir(parents=True, exist_ok=True)
    log_file = os.path.join(log_path, "processor.log.txt")
    logger = logging.getLogger("processor")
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
    p = argparse.ArgumentParser(description="Processor - Bronze vers Silver")
    p.add_argument("--hdfs-raw",    default="hdfs://namenode:9000/data/raw")
    p.add_argument("--hdfs-silver", default="hdfs://namenode:9000/data/silver")
    p.add_argument("--hive-db",     default="silver")
    p.add_argument("--log-path",    default="/opt/pipeline/logs")
    return p.parse_args()


# ─────────────────────────────────────────────
# SparkSession avec support Hive
# ─────────────────────────────────────────────
def create_spark():
    return (
        SparkSession.builder
        .appName("processor")
        .config("spark.sql.warehouse.dir", "hdfs://namenode:9000/user/hive/warehouse")
        .config("spark.hadoop.hive.metastore.uris", "thrift://hive-metastore:9083")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.parquet.filterPushdown", "true")
        .enableHiveSupport()
        .getOrCreate()
    )


# ─────────────────────────────────────────────
# ETAPE 1 - Lecture Bronze
# ─────────────────────────────────────────────
def read_bronze(spark, args, log):
    log.info("Lecture des tables Bronze depuis HDFS...")

    df_flights = spark.read.parquet(f"{args.hdfs_raw}/flights/").limit(100000)
    df_airports = spark.read.parquet(f"{args.hdfs_raw}/airports/")
    df_companies = spark.read.parquet(f"{args.hdfs_raw}/companies/")

    log.info(f"  flights   : {df_flights.count():,} lignes")
    log.info(f"  airports  : {df_airports.count():,} lignes")
    log.info(f"  companies : {df_companies.count():,} lignes")

    return df_flights, df_airports, df_companies


# ─────────────────────────────────────────────
# ETAPE 2 - Validation et nettoyage Flights
# 6 regles de validation
# ─────────────────────────────────────────────
def validate_flights(df, log):
    log.info("=" * 60)
    log.info("VALIDATION FLIGHTS - 6 regles")
    log.info("=" * 60)

    total_before = df.count()
    log.info(f"Lignes avant validation : {total_before:,}")

    # ── R1 : year non null et compris entre 2005 et 2008 ──────────
    r1_rejected = df.filter(
        F.col("year").isNull() |
        (F.col("year") < 2005) |
        (F.col("year") > 2008)
    ).count()
    df = df.filter(
        F.col("year").isNotNull() &
        (F.col("year") >= 2005) &
        (F.col("year") <= 2008)
    )
    log.info(f"R1 - year entre 2005 et 2008         : {r1_rejected:,} rejets")

    # ── R2 : unique_carrier non null, longueur 2 ──────────────────
    r2_rejected = df.filter(
        F.col("unique_carrier").isNull() |
        (F.length(F.trim(F.col("unique_carrier"))) != 2)
    ).count()
    df = df.filter(
        F.col("unique_carrier").isNotNull() &
        (F.length(F.trim(F.col("unique_carrier"))) == 2)
    )
    log.info(f"R2 - unique_carrier longueur 2       : {r2_rejected:,} rejets")

    # ── R3 : origin et dest non null, longueur 3, differents ──────
    r3_rejected = df.filter(
        F.col("origin").isNull() |
        F.col("dest").isNull() |
        (F.length(F.trim(F.col("origin"))) != 3) |
        (F.length(F.trim(F.col("dest"))) != 3) |
        (F.trim(F.col("origin")) == F.trim(F.col("dest")))
    ).count()
    df = df.filter(
        F.col("origin").isNotNull() &
        F.col("dest").isNotNull() &
        (F.length(F.trim(F.col("origin"))) == 3) &
        (F.length(F.trim(F.col("dest"))) == 3) &
        (F.trim(F.col("origin")) != F.trim(F.col("dest")))
    )
    log.info(f"R3 - origin/dest valides             : {r3_rejected:,} rejets")

    # ── R4 : distance > 0 ─────────────────────────────────────────
    r4_rejected = df.filter(
        F.col("distance").isNull() |
        (F.col("distance").cast("float") <= 0)
    ).count()
    df = df.filter(
        F.col("distance").isNotNull() &
        (F.col("distance").cast("float") > 0)
    )
    log.info(f"R4 - distance > 0                    : {r4_rejected:,} rejets")

    # ── R5 : cancelled non null (0 ou 1) ──────────────────────────
    r5_rejected = df.filter(
        F.col("cancelled").isNull() |
        (~F.col("cancelled").isin(0, 1))
    ).count()
    df = df.filter(
        F.col("cancelled").isNotNull() &
        F.col("cancelled").isin(0, 1)
    )
    log.info(f"R5 - cancelled valide (0 ou 1)       : {r5_rejected:,} rejets")

    # ── R6 : si non annule, arrival_delay et departure_delay ──────
    #         ne peuvent pas etre tous les deux nuls
    r6_rejected = df.filter(
        (F.col("cancelled") == 0) &
        F.col("arrival_delay").isNull() &
        F.col("departure_delay").isNull()
    ).count()
    df = df.filter(
        ~(
            (F.col("cancelled") == 0) &
            F.col("arrival_delay").isNull() &
            F.col("departure_delay").isNull()
        )
    )
    log.info(f"R6 - delays valides si non annule    : {r6_rejected:,} rejets")

    total_after = df.count()
    total_rejected = total_before - total_after
    log.info(f"Lignes apres validation  : {total_after:,}")
    log.info(f"Total rejets             : {total_rejected:,} ({100*total_rejected/total_before:.2f}%)")

    return df


# ─────────────────────────────────────────────
# ETAPE 3 - Nettoyage et typage Flights
# ─────────────────────────────────────────────
def clean_flights(df, log):
    log.info("Nettoyage et typage flights...")

    df = df \
        .withColumn("unique_carrier",   F.trim(F.upper(F.col("unique_carrier")))) \
        .withColumn("origin",           F.trim(F.upper(F.col("origin")))) \
        .withColumn("dest",             F.trim(F.upper(F.col("dest")))) \
        .withColumn("distance",         F.col("distance").cast("float")) \
        .withColumn("arrival_delay",    F.when(F.col("arrival_delay").isNull(), 0)
                                         .otherwise(F.col("arrival_delay"))) \
        .withColumn("departure_delay",  F.when(F.col("departure_delay").isNull(), 0)
                                         .otherwise(F.col("departure_delay"))) \
        .withColumn("is_cancelled",     F.col("cancelled").cast("boolean")) \
        .withColumn("year_month",       F.concat(
                                            F.col("year").cast("string"),
                                            F.lit("-"),
                                            F.lpad(F.col("month").cast("string"), 2, "0")
                                        )) \
        .withColumn("dep_hour",         (F.col("actual_departure_time") / 100).cast("int")) \
        .withColumn("dep_hour_slot",    F.when(F.col("dep_hour").between(0, 5),   "00-05")
                                         .when(F.col("dep_hour").between(6, 9),   "06-09")
                                         .when(F.col("dep_hour").between(10, 12), "10-12")
                                         .when(F.col("dep_hour").between(13, 17), "13-17")
                                         .when(F.col("dep_hour").between(18, 21), "18-21")
                                         .otherwise("22-23"))

    log.info("Nettoyage flights termine.")
    return df


# ─────────────────────────────────────────────
# ETAPE 4 - Nettoyage Airports et Companies
# ─────────────────────────────────────────────
def clean_airports(df, log):
    log.info("Nettoyage airports...")
    df = df \
        .withColumn("iata",      F.trim(F.upper(F.col("iata")))) \
        .withColumn("icao",      F.trim(F.upper(F.col("icao")))) \
        .withColumn("latitude",  F.col("latitude").cast("double")) \
        .withColumn("longitude", F.col("longitude").cast("double")) \
        .withColumn("altitude",  F.col("altitude").cast("int")) \
        .filter(F.col("iata").isNotNull() & (F.col("iata") != "\\N") & (F.length(F.col("iata")) == 3))
    log.info("Nettoyage airports termine.")
    return df


def clean_companies(df, log):
    log.info("Nettoyage companies...")
    df = df \
        .withColumn("iata",     F.trim(F.upper(F.col("iata")))) \
        .withColumn("icao",     F.trim(F.upper(F.col("icao")))) \
        .withColumn("is_active", F.when(F.upper(F.col("active")) == "Y", True).otherwise(False)) \
        .filter(F.col("iata").isNotNull() & (F.col("iata") != "\\N") & (F.col("iata") != "-"))
    log.info("Nettoyage companies termine.")
    return df


# ─────────────────────────────────────────────
# ETAPE 5 - Jointures LEFT JOIN
# ─────────────────────────────────────────────
def join_datasets(df_flights, df_airports, df_companies, log):
    log.info("=" * 60)
    log.info("JOINTURES LEFT JOIN")
    log.info("=" * 60)

    # Renommer colonnes airports pour eviter ambiguite
    airports_origin = df_airports.select(
        F.col("iata").alias("origin_iata"),
        F.col("name").alias("origin_airport_name"),
        F.col("city").alias("origin_city"),
        F.col("country").alias("origin_country"),
        F.col("latitude").alias("origin_lat"),
        F.col("longitude").alias("origin_lon")
    )

    airports_dest = df_airports.select(
        F.col("iata").alias("dest_iata"),
        F.col("name").alias("dest_airport_name"),
        F.col("city").alias("dest_city"),
        F.col("country").alias("dest_country"),
        F.col("latitude").alias("dest_lat"),
        F.col("longitude").alias("dest_lon")
    )

    companies_clean = df_companies.select(
        F.col("iata").alias("carrier_iata"),
        F.col("name").alias("airline_name"),
        F.col("country").alias("airline_country"),
        F.col("is_active")
    )

    # LEFT JOIN flights -> airports origine
    df = df_flights.join(
        airports_origin,
        df_flights["origin"] == airports_origin["origin_iata"],
        "left"
    )
    log.info("JOIN airports origine OK")

    # LEFT JOIN -> airports destination
    df = df.join(
        airports_dest,
        df["dest"] == airports_dest["dest_iata"],
        "left"
    )
    log.info("JOIN airports destination OK")

    # LEFT JOIN -> companies
    df = df.join(
        companies_clean,
        df["unique_carrier"] == companies_clean["carrier_iata"],
        "left"
    )
    log.info("JOIN companies OK")

    # Colonnes de qualite : flag match/no-match
    df = df \
        .withColumn("airport_matched",  F.when(F.col("origin_airport_name").isNotNull(), 1).otherwise(0)) \
        .withColumn("airline_matched",  F.when(F.col("airline_name").isNotNull(), 1).otherwise(0))

    # Stats de match
    total = df.count()
    airport_matched = df.filter(F.col("airport_matched") == 1).count()
    airline_matched = df.filter(F.col("airline_matched") == 1).count()

    log.info(f"Taux match airports  : {100*airport_matched/total:.2f}%")
    log.info(f"Taux match airlines  : {100*airline_matched/total:.2f}%")

    return df


# ─────────────────────────────────────────────
# ETAPE 6 - Window Functions (3 requises)
# ─────────────────────────────────────────────
def apply_window_functions(df, log):
    log.info("=" * 60)
    log.info("WINDOW FUNCTIONS")
    log.info("=" * 60)

    # persist(DISK_ONLY) - evite l'OutOfMemory sur 24M lignes
    # DISK_ONLY ecrit sur disque au lieu de RAM
    log.info("persist(DISK_ONLY) du DataFrame enrichi...")
    df.persist(StorageLevel.DISK_ONLY)
    log.info("Pause 120s - observable dans Spark UI http://localhost:4040")
    time.sleep(120)

    # ── W1 : RANK retard par compagnie ────────────────────────────
    # Classement des vols par retard d'arrivee, partitionne par compagnie
    w1 = Window.partitionBy("unique_carrier").orderBy(F.col("arrival_delay").desc())
    df = df.withColumn("delay_rank_per_carrier", F.rank().over(w1))
    log.info("W1 - RANK retard par compagnie OK")

    # ── W2 : AVG retard mensuel par compagnie ─────────────────────
    # Retard moyen glissant partitionne par compagnie et mois
    w2 = Window.partitionBy("unique_carrier", "year_month")
    df = df.withColumn("monthly_avg_delay_carrier", F.avg("arrival_delay").over(w2))
    log.info("W2 - AVG retard mensuel par compagnie OK")

    # ── W3 : DENSE_RANK trafic par route, partitionne par year ──
    # Partition par year pour eviter le full shuffle sur 24M lignes
    route_counts = df.groupBy("year", "origin", "dest").agg(
        F.count("*").alias("route_flight_count")
    )
    df = df.join(route_counts, on=["year", "origin", "dest"], how="left")

    w3 = Window.partitionBy("year").orderBy(F.col("route_flight_count").desc())
    df = df.withColumn("route_traffic_rank", F.dense_rank().over(w3))
    log.info("W3 - DENSE_RANK trafic par route (partitionne par year) OK")

    df.show(5)
    return df


# ─────────────────────────────────────────────
# ETAPE 7 - Ecriture Silver HDFS + Hive
# ─────────────────────────────────────────────
def write_silver(spark, df_enriched, df_airports, df_companies, args, log, today):
    log.info("=" * 60)
    log.info("ECRITURE COUCHE SILVER - saveAsTable style prof")
    log.info("=" * 60)

    # Creer la base Hive silver si elle n'existe pas
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {args.hive_db}")
    spark.sql(f"USE {args.hive_db}")
    log.info(f"Base Hive '{args.hive_db}' prete.")

    # ── Table 1 : silver_flights_enriched ────────────────────────
    log.info("Ecriture silver_flights_enriched...")
    (
        df_enriched
        .repartition(4)
        .write
        .mode("overwrite")
        .format("parquet")
        .partitionBy("ingestion_year", "ingestion_month", "ingestion_day")
        .saveAsTable(f"{args.hive_db}.silver_flights_enriched")
    )
    log.info("Table Hive silver_flights_enriched creee.")

    # ── Table 2 : silver_airports ─────────────────────────────────
    log.info("Ecriture silver_airports...")
    (
        df_airports
        .repartition(1)
        .write
        .mode("overwrite")
        .format("parquet")
        .partitionBy("ingestion_year", "ingestion_month", "ingestion_day")
        .saveAsTable(f"{args.hive_db}.silver_airports")
    )
    log.info("Table Hive silver_airports creee.")

    # ── Table 3 : silver_companies ────────────────────────────────
    log.info("Ecriture silver_companies...")
    (
        df_companies
        .repartition(1)
        .write
        .mode("overwrite")
        .format("parquet")
        .partitionBy("ingestion_year", "ingestion_month", "ingestion_day")
        .saveAsTable(f"{args.hive_db}.silver_companies")
    )
    log.info("Table Hive silver_companies creee.")

    log.info("Ecriture Silver terminee.")


# ─────────────────────────────────────────────
# Main
# ─────────────────────────────────────────────
def main():
    args  = parse_args()
    log   = setup_logger(args.log_path)
    today = date.today()
    spark = create_spark()
    spark.sparkContext.setLogLevel("WARN")

    t0 = time.time()
    log.info("=" * 60)
    log.info("DEMARRAGE processor.py")
    log.info(f"Date        : {today}")
    log.info(f"HDFS raw    : {args.hdfs_raw}")
    log.info(f"HDFS silver : {args.hdfs_silver}")
    log.info(f"Hive DB     : {args.hive_db}")
    log.info("=" * 60)

    # 1. Lecture Bronze
    df_flights, df_airports, df_companies = read_bronze(spark, args, log)

    # 2. Validation Flights (6 regles)
    df_flights = validate_flights(df_flights, log)

    # 3. Nettoyage et typage
    df_flights   = clean_flights(df_flights, log)
    df_airports  = clean_airports(df_airports, log)
    df_companies = clean_companies(df_companies, log)

    # 4. Jointures LEFT JOIN
    df_enriched = join_datasets(df_flights, df_airports, df_companies, log)

    # 5. Window functions + persist()
    df_enriched = apply_window_functions(df_enriched, log)

    # 6. Ecriture Silver + tables Hive
    write_silver(spark, df_enriched, df_airports, df_companies, args, log, today)

    log.info("=" * 60)
    log.info("RESUME PROCESSOR")
    log.info(f"Duree totale : {time.time() - t0:.1f}s")
    log.info("=" * 60)

    spark.stop()


if __name__ == "__main__":
    main()
