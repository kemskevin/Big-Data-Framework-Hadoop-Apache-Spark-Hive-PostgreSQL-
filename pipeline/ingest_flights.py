
import os, sys, logging, argparse, time
from pathlib import Path
import pandas as pd
import pyarrow.parquet as pq
import psycopg2
from psycopg2.extras import execute_values

def setup_logger(log_path):
    Path(log_path).mkdir(parents=True, exist_ok=True)
    log_file = os.path.join(log_path, "ingest_flights.log.txt")
    logger = logging.getLogger("ingest_flights")
    logger.setLevel(logging.INFO)
    fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(message)s", "%Y-%m-%d %H:%M:%S")
    fh = logging.FileHandler(log_file, encoding="utf-8"); fh.setFormatter(fmt)
    ch = logging.StreamHandler(sys.stdout); ch.setFormatter(fmt)
    logger.addHandler(fh); logger.addHandler(ch)
    return logger

def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument("--parquet-path", default="/tmp/kaggle_flights/airline.parquet")
    p.add_argument("--pg-host",      default="localhost")
    p.add_argument("--pg-port",      type=int, default=5433)
    p.add_argument("--pg-db",        default="flights_raw")
    p.add_argument("--pg-user",      default="flights_user")
    p.add_argument("--pg-pass",      default="flights_pass")
    p.add_argument("--year-start",   type=int, default=2000)
    p.add_argument("--min-rows",     type=int, default=500_000)
    p.add_argument("--batch-size",   type=int, default=50_000)
    p.add_argument("--log-path",     default="./pipeline/logs")
    return p.parse_args()

def connect_pg(args, log):
    dsn = f"host={args.pg_host} port={args.pg_port} dbname={args.pg_db} user={args.pg_user} password={args.pg_pass}"
    for attempt in range(1, 11):
        try:
            conn = psycopg2.connect(dsn)
            log.info(f"Connexion PostgreSQL OK ({args.pg_host}:{args.pg_port}/{args.pg_db})")
            return conn
        except psycopg2.OperationalError as e:
            log.warning(f"Tentative {attempt}/10 : {e}. Retry dans 5s...")
            time.sleep(5)
    log.error("Connexion PostgreSQL impossible."); sys.exit(1)

def read_filtered(parquet_path, year_start, min_rows, log):
    YEAR_FLOOR = 1987
    while year_start >= YEAR_FLOOR:
        log.info(f"Lecture Parquet avec filtre year >= {year_start}...")
        dataset = pq.ParquetDataset(parquet_path, filters=[("year", ">=", year_start)], use_legacy_dataset=False)
        df = dataset.read().to_pandas()
        count = len(df)
        log.info(f"year >= {year_start} -> {count:,} lignes")
        if count >= min_rows:
            log.info(f"Seuil atteint. Periode retenue : year >= {year_start}")
            return df, year_start
        else:
            log.warning(f"Volume insuffisant ({count:,} < {min_rows:,}). Extension : {year_start} -> {year_start-1}")
            year_start -= 1
    log.error("Seuil inaccessible."); sys.exit(1)

COLUMNS = [
    "year","month","day_of_month","day_of_week",
    "actual_departure_time","scheduled_departure_time",
    "actual_arrival_time","scheduled_arrival_time",
    "unique_carrier","flight_number","plane_tail_number",
    "actual_elapsed_time","scheduled_elapsed_time","air_time",
    "arrival_delay","departure_delay","origin","dest","distance",
    "taxi_in","taxi_out","cancelled","cancellation_code","diverted",
    "carrier_delay","weather_delay","nas_delay","security_delay","late_aircraft_delay","date"
]

CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS flights_raw (
    year SMALLINT, month SMALLINT, day_of_month SMALLINT, day_of_week SMALLINT,
    actual_departure_time INTEGER, scheduled_departure_time INTEGER,
    actual_arrival_time INTEGER, scheduled_arrival_time INTEGER,
    unique_carrier VARCHAR(10), flight_number INTEGER, plane_tail_number VARCHAR(10),
    actual_elapsed_time INTEGER, scheduled_elapsed_time INTEGER, air_time INTEGER,
    arrival_delay INTEGER, departure_delay INTEGER,
    origin VARCHAR(5), dest VARCHAR(5), distance VARCHAR(10),
    taxi_in INTEGER, taxi_out INTEGER, cancelled INTEGER,
    cancellation_code VARCHAR(5), diverted INTEGER,
    carrier_delay INTEGER, weather_delay INTEGER, nas_delay INTEGER,
    security_delay INTEGER, late_aircraft_delay INTEGER, date DATE
);
CREATE INDEX IF NOT EXISTS idx_flights_year    ON flights_raw (year);
CREATE INDEX IF NOT EXISTS idx_flights_carrier ON flights_raw (unique_carrier);
CREATE INDEX IF NOT EXISTS idx_flights_origin  ON flights_raw (origin);
CREATE INDEX IF NOT EXISTS idx_flights_dest    ON flights_raw (dest);
CREATE TABLE IF NOT EXISTS ingestion_log (
    id SERIAL PRIMARY KEY, ingested_at TIMESTAMP DEFAULT NOW(),
    rows_inserted BIGINT, year_min SMALLINT, year_max SMALLINT, status VARCHAR(20)
);
"""

def align_columns(df, log):
    for col in COLUMNS:
        if col not in df.columns:
            log.warning(f"Colonne manquante : '{col}' -> NULL")
            df[col] = None
    return df[COLUMNS]

def insert_batches(df, conn, batch_size, log):
    cur = conn.cursor()
    sql = "INSERT INTO flights_raw ({}) VALUES %s".format(", ".join(COLUMNS))
    log.info("TRUNCATE TABLE flights_raw...")
    cur.execute("TRUNCATE TABLE flights_raw;"); conn.commit()
    total = len(df); n_batches = (total + batch_size - 1) // batch_size; inserted = 0
    log.info(f"Insertion : {total:,} lignes en {n_batches} batches...")
    for i in range(0, total, batch_size):
        batch = df.iloc[i: i + batch_size]
        records = [tuple(None if pd.isna(v) else v for v in row) for row in batch.itertuples(index=False)]
        execute_values(cur, sql, records, page_size=1000); conn.commit()
        inserted += len(records)
        b = i // batch_size + 1
        if b % 5 == 0 or b == n_batches:
            log.info(f"  Batch {b}/{n_batches} — {inserted:,}/{total:,} ({inserted/total*100:.1f}%)")
    cur.close()
    return inserted

def main():
    args = parse_args(); log = setup_logger(args.log_path); t0 = time.time()
    log.info("=" * 60)
    log.info("DEMARRAGE ingest_flights.py")
    log.info(f"Source  : {args.parquet_path}")
    log.info(f"Filtre  : year >= {args.year_start} | Seuil : {args.min_rows:,} lignes")
    log.info(f"Cible   : {args.pg_host}:{args.pg_port}/{args.pg_db}")
    log.info("=" * 60)
    df, _ = read_filtered(args.parquet_path, args.year_start, args.min_rows, log)
    df = align_columns(df, log)
    year_min, year_max = int(df["year"].min()), int(df["year"].max())
    log.info(f"Plage retenue : {year_min}-{year_max} | {len(df):,} lignes")
    conn = connect_pg(args, log)
    cur = conn.cursor(); cur.execute(CREATE_TABLE_SQL); conn.commit(); cur.close()
    inserted = insert_batches(df, conn, args.batch_size, log)
    try:
        cur = conn.cursor()
        cur.execute("INSERT INTO ingestion_log (rows_inserted, year_min, year_max, status) VALUES (%s,%s,%s,%s)",
                    (inserted, year_min, year_max, "SUCCESS"))
        conn.commit(); cur.close()
    except Exception as e:
        log.warning(f"ingestion_log non ecrit : {e}")
    conn.close()
    log.info("=" * 60)
    log.info(f"SUCCES — {inserted:,} lignes inserees en {time.time()-t0:.1f}s")
    log.info("=" * 60)

if __name__ == "__main__":
    main()
