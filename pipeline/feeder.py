# -*- coding: utf-8 -*-

import os
import sys
import logging
import argparse
import time
from datetime import date
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType



# Logger

def setup_logger(log_path: str) -> logging.Logger:
    Path(log_path).mkdir(parents=True, exist_ok=True)
    log_file = os.path.join(log_path, "feeder.log.txt")
    logger = logging.getLogger("feeder")
    logger.setLevel(logging.INFO)
    fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(message)s", "%Y-%m-%d %H:%M:%S")
    fh = logging.FileHandler(log_file, encoding="utf-8")
    fh.setFormatter(fmt)
    ch = logging.StreamHandler(sys.stdout)
    ch.setFormatter(fmt)
    logger.addHandler(fh)
    logger.addHandler(ch)
    return logger


# Arguments

def parse_args():
    p = argparse.ArgumentParser(description="Feeder - ingestion Bronze vers HDFS")
    p.add_argument("--dataset",        type=str, default="all",
                   help="airports | flights | companies | all")
    p.add_argument("--flights-input",  type=str, default="/source/data/airline.parquet")
    p.add_argument("--year-start",     type=int, default=2005)
    p.add_argument("--min-rows",       type=int, default=100_000)
    p.add_argument("--airlines-input", type=str, default="/source/data/airlines.csv")
    p.add_argument("--pg-host",        type=str, default="postgres-source")
    p.add_argument("--pg-port",        type=int, default=5432)
    p.add_argument("--pg-db",          type=str, default="airports_raw")
    p.add_argument("--pg-user",        type=str, default="airports_user")
    p.add_argument("--pg-pass",        type=str, default="airports_pass")
    p.add_argument("--hdfs-raw",       type=str, default="hdfs://namenode:9000/data/raw")
    p.add_argument("--log-path",       type=str, default="/opt/pipeline/logs",
                   help="Chemin logs dans /pipeline/")
    return p.parse_args()



# SparkSession

def create_spark() -> SparkSession:
    return (
        SparkSession.builder
        .appName("feeder")
        .config("spark.sql.parquet.mergeSchema", "true")
        .config("spark.sql.parquet.filterPushdown", "true")
        .config("spark.sql.adaptive.enabled", "true")
        .getOrCreate()
    )


# ─────────────────────────────────────────────
# Utilitaire : ajout colonnes partitionnement
# ─────────────────────────────────────────────
def add_ingestion_date(df, today):
    return (
        df
        .withColumn("ingestion_year",  F.lit(today.year))
        .withColumn("ingestion_month", F.lit(today.month))
        .withColumn("ingestion_day",   F.lit(today.day))
    )


# ─────────────────────────────────────────────
# DS1 - Airports : PostgreSQL → HDFS
# ─────────────────────────────────────────────
def ingest_airports(spark, args, log, today):
    log.info("=" * 60)
    log.info("DATASET 1 - AIRPORTS (postgres-source → HDFS)")
    log.info(f"Source : {args.pg_host}:{args.pg_port}/{args.pg_db}")
    log.info("=" * 60)

    jdbc_url = (
        f"jdbc:postgresql://{args.pg_host}:{args.pg_port}/{args.pg_db}"
    )
    props = {
        "user":     args.pg_user,
        "password": args.pg_pass,
        "driver":   "org.postgresql.Driver"
    }

    df = spark.read.jdbc(url=jdbc_url, table="airports_raw", properties=props)

    # Ajout date d'ingestion (style prof)
    df2 = add_ingestion_date(df, today)

    df2.cache()
    df2.show(5)
    count = df2.count()
    log.info(f"Nombre de lignes : {count:,}")
    log.info("Pause 120s - observable dans Spark UI http://localhost:4040")
    time.sleep(120)

    output_path = f"{args.hdfs_raw}/airports"
    log.info(f"Écriture → {output_path}")

    (
        df2.repartition(1)
        .write
        .mode("overwrite")
        .partitionBy("ingestion_year", "ingestion_month", "ingestion_day")
        .parquet(output_path)
    )

    log.info(f"OK - airports/year={today.year}/month={today.month}/day={today.day}")
    df2.unpersist()
    return count


# ─────────────────────────────────────────────
# DS2 - Flights : Parquet local → HDFS (year >= 2005)
# ─────────────────────────────────────────────
def ingest_flights(spark, args, log, today):
    log.info("=" * 60)
    log.info("DATASET 2 - FLIGHTS (Parquet local → HDFS)")
    log.info(f"Source    : {args.flights_input}")
    log.info(f"Filtre    : year >= {args.year_start}")
    log.info("=" * 60)

    year_start = args.year_start
    YEAR_FLOOR = 1987

    log.info("Lecture Parquet Flights (partitionné par year/day_of_week)...")
    df_raw = (
        spark.read
        .option("mergeSchema", "true")
        .option("basePath", args.flights_input)
        .parquet(args.flights_input)
    )

    # Boucle adaptative - style prof
    df_filtered = None
    count = 0
    while year_start >= YEAR_FLOOR:
        log.info(f"Filtrage year >= {year_start}...")
        df_filtered = df_raw.filter(F.col("year") >= year_start)

        df_filtered.cache()
        count = df_filtered.count()
        log.info(f"year >= {year_start} → {count:,} lignes")

        if count >= args.min_rows:
            log.info(f"Seuil atteint ({count:,}). Période retenue : year >= {year_start}")
            break
        else:
            log.warning(
                f"Insuffisant ({count:,} < {args.min_rows:,}). "
                f"Extension : {year_start} → {year_start - 1}"
            )
            df_filtered.unpersist()
            year_start -= 1
    else:
        log.error("Impossible d'atteindre le seuil minimum. Arrêt.")
        sys.exit(1)

    # Ajout date d'ingestion
    df2 = add_ingestion_date(df_filtered, today)
    df2.show(5)
    log.info("Pause 120s - observable dans Spark UI http://localhost:4040")
    time.sleep(120)

    output_path = f"{args.hdfs_raw}/flights"
    log.info(f"Écriture → {output_path}")

    (
        df2.repartition(4)
        .write
        .mode("overwrite")
        .partitionBy("ingestion_year", "ingestion_month", "ingestion_day")
        .parquet(output_path)
    )

    log.info(f"OK - flights/year={today.year}/month={today.month}/day={today.day}")
    df_filtered.unpersist()
    return count


# ─────────────────────────────────────────────
# DS3 - Companies/Airlines : CSV local → HDFS
# ─────────────────────────────────────────────
AIRLINES_SCHEMA = StructType([
    StructField("airline_id", StringType(), True),
    StructField("name",       StringType(), True),
    StructField("alias",      StringType(), True),
    StructField("iata",       StringType(), True),
    StructField("icao",       StringType(), True),
    StructField("callsign",   StringType(), True),
    StructField("country",    StringType(), True),
    StructField("active",     StringType(), True),
])


def ingest_companies(spark, args, log, today):
    log.info("=" * 60)
    log.info("DATASET 3 - COMPANIES (CSV local → HDFS)")
    log.info(f"Source : {args.airlines_input}")
    log.info("=" * 60)

    df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv(args.airlines_input)
    )

    # Renommer les colonnes (espaces invalides pour Parquet)
    df = df.toDF("airline_id", "name", "alias", "iata", "icao", "callsign", "country", "active")

    # Nettoyage valeurs nulles OpenFlights (\N)
    df = df.replace("\\N", None)

    # Ajout date d'ingestion
    df2 = add_ingestion_date(df, today)

    df2.cache()
    df2.show(5)
    count = df2.count()
    log.info(f"Nombre de lignes : {count:,}")
    log.info("Pause 120s - observable dans Spark UI http://localhost:4040")
    time.sleep(120)
    output_path = f"{args.hdfs_raw}/companies"
    log.info(f"Écriture → {output_path}")

    (
        df2.repartition(1)
        .write
        .mode("overwrite")
        .partitionBy("ingestion_year", "ingestion_month", "ingestion_day")
        .parquet(output_path)
    )

    log.info(f"OK - companies/year={today.year}/month={today.month}/day={today.day}")
    df2.unpersist()
    return count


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
    log.info("DÉMARRAGE feeder.py")
    log.info(f"Dataset(s)       : {args.dataset}")
    log.info(f"Date d'ingestion : {today}")
    log.info(f"HDFS raw         : {args.hdfs_raw}")
    log.info("=" * 60)

    results = {}
    ds = args.dataset.lower()

    if ds in ("airports", "all"):
        results["airports"] = ingest_airports(spark, args, log, today)

    if ds in ("flights", "all"):
        results["flights"] = ingest_flights(spark, args, log, today)

    if ds in ("companies", "all"):
        results["companies"] = ingest_companies(spark, args, log, today)

    log.info("=" * 60)
    log.info("RÉSUMÉ FEEDER")
    for name, count in results.items():
        log.info(f"  {name:12s} → {count:>12,} lignes")
    log.info(f"Durée totale     : {time.time() - t0:.1f}s")
    log.info(f"Partitions HDFS  : year={today.year}/month={today.month}/day={today.day}")
    log.info("=" * 60)

    spark.stop()


if __name__ == "__main__":
    main()
