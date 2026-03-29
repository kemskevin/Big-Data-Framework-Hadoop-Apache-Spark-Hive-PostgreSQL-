"""
ingest_airports.py
------------------
Script Python (sans Spark) :
  1. Télécharge le dataset OpenFlights Airports via l'API Kaggle
  2. Extrait et lit le CSV
  3. Insère dans postgres-source (table airports_raw)
  4. Écrit un log dans /opt/pipeline/logs/

Usage (depuis la machine locale) :
  python source/ingest_airports.py \
    --pg-host  localhost \
    --pg-port  5433 \
    --pg-db    airports_raw \
    --pg-user  airports_user \
    --pg-pass  airports_pass \
    --log-path ./pipeline/logs
"""

import os
import sys
import zipfile
import logging
import argparse
import time
from pathlib import Path

import pandas as pd
import psycopg2
from psycopg2.extras import execute_values
import kaggle


# ─────────────────────────────────────────────
# Logger
# ─────────────────────────────────────────────
def setup_logger(log_path: str) -> logging.Logger:
    Path(log_path).mkdir(parents=True, exist_ok=True)
    log_file = os.path.join(log_path, "ingest_airports.log.txt")
    logger = logging.getLogger("ingest_airports")
    logger.setLevel(logging.INFO)
    fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(message)s", "%Y-%m-%d %H:%M:%S")
    logger.addHandler(logging.FileHandler(log_file, encoding="utf-8"))
    logger.addHandler(logging.StreamHandler(sys.stdout))
    for h in logger.handlers:
        h.setFormatter(fmt)
    return logger


# ─────────────────────────────────────────────
# Arguments
# ─────────────────────────────────────────────
def parse_args():
    p = argparse.ArgumentParser(description="Ingest Airports Kaggle → postgres-source")
    p.add_argument("--kaggle-dataset", default="divyanshrai/openflights-airports-database-2017")
    p.add_argument("--download-dir",   default="/tmp/kaggle_airports")
    p.add_argument("--pg-host",        default="localhost")
    p.add_argument("--pg-port",        type=int, default=5433)
    p.add_argument("--pg-db",          default="airports_raw")
    p.add_argument("--pg-user",        default="airports_user")
    p.add_argument("--pg-pass",        default="airports_pass")
    p.add_argument("--log-path",       default="./pipeline/logs")
    p.add_argument("--batch-size",     type=int, default=5_000)
    return p.parse_args()


# ─────────────────────────────────────────────
# Colonnes attendues (OpenFlights airports)
# ─────────────────────────────────────────────
COLUMNS = [
    "airport_id", "name", "city", "country",
    "iata", "icao", "latitude", "longitude",
    "altitude", "timezone", "dst", "tz", "type", "source"
]


# ─────────────────────────────────────────────
# Download Kaggle
# ─────────────────────────────────────────────
def download(slug: str, dest: str, log) -> str:
    Path(dest).mkdir(parents=True, exist_ok=True)
    log.info(f"Téléchargement Kaggle : {slug}")
    kaggle.api.authenticate()
    kaggle.api.dataset_download_files(slug, path=dest, unzip=False, quiet=False)

    zips = list(Path(dest).glob("*.zip"))
    if not zips:
        raise FileNotFoundError(f"Aucun ZIP trouvé dans {dest}")

    log.info(f"Extraction du ZIP : {zips[0]}")
    with zipfile.ZipFile(zips[0]) as zf:
        log.info(f"Contenu : {zf.namelist()}")
        zf.extractall(dest)

    # Chercher le CSV (nom peut varier selon le dataset)
    csvs = list(Path(dest).glob("**/*.csv"))
    if not csvs:
        # Essayer aussi les .dat (OpenFlights)
        csvs = list(Path(dest).glob("**/*.dat"))
    if not csvs:
        raise FileNotFoundError(f"Aucun CSV/DAT trouvé dans {dest}")

    log.info(f"Fichier trouvé : {csvs[0]}")
    return str(csvs[0])


# ─────────────────────────────────────────────
# Chargement CSV
# ─────────────────────────────────────────────
def load_csv(path: str, log) -> pd.DataFrame:
    log.info(f"Lecture du fichier : {path}")

    # OpenFlights n'a pas d'en-tête → on applique nos colonnes
    try:
        df = pd.read_csv(path, header=None, names=COLUMNS,
                         encoding="utf-8", low_memory=False)
    except UnicodeDecodeError:
        df = pd.read_csv(path, header=None, names=COLUMNS,
                         encoding="latin-1", low_memory=False)

    # Si le fichier a un en-tête, le détecter
    if df.iloc[0]["airport_id"] in ("airport_id", "Airport ID", "id"):
        df = df.iloc[1:].reset_index(drop=True)

    # Nettoyer airport_id
    df["airport_id"] = pd.to_numeric(df["airport_id"], errors="coerce")

    # Remplacer \N (valeur nulle OpenFlights) par None
    df = df.replace(r"\\N", None, regex=True)

    log.info(f"{len(df):,} lignes chargées — colonnes : {list(df.columns)}")
    return df


# ─────────────────────────────────────────────
# Insertion PostgreSQL
# ─────────────────────────────────────────────
def insert(df: pd.DataFrame, args, log) -> int:
    log.info(f"Connexion à PostgreSQL : {args.pg_host}:{args.pg_port}/{args.pg_db}")

    conn = None
    for attempt in range(10):
        try:
            conn = psycopg2.connect(
                host=args.pg_host, port=args.pg_port,
                dbname=args.pg_db, user=args.pg_user, password=args.pg_pass
            )
            log.info("Connexion établie.")
            break
        except psycopg2.OperationalError as e:
            log.warning(f"Tentative {attempt+1}/10 : {e}. Attente 5s...")
            time.sleep(5)

    if conn is None:
        log.error("Connexion impossible après 10 tentatives.")
        sys.exit(1)

    cur = conn.cursor()
    cur.execute("TRUNCATE TABLE airports_raw;")
    conn.commit()

    col_str = ", ".join(COLUMNS)
    sql = f"INSERT INTO airports_raw ({col_str}) VALUES %s"

    total = 0
    bs = args.batch_size
    n_batches = (len(df) + bs - 1) // bs
    log.info(f"Insertion de {len(df):,} lignes en {n_batches} batches...")

    for i in range(0, len(df), bs):
        batch = df.iloc[i:i+bs]
        records = [
            tuple(None if pd.isna(v) else v for v in row)
            for row in batch.itertuples(index=False)
        ]
        execute_values(cur, sql, records)
        conn.commit()
        total += len(records)
        batch_num = i // bs + 1
        if batch_num % 5 == 0 or batch_num == n_batches:
            log.info(f"  Batch {batch_num}/{n_batches} — {total:,} lignes insérées")

    # Log d'ingestion
    cur.execute(
        "INSERT INTO ingestion_log (dataset, rows_inserted, source_slug, status) VALUES (%s,%s,%s,%s)",
        ("airports", total, args.kaggle_dataset, "SUCCESS")
    )
    conn.commit()
    cur.close()
    conn.close()
    return total


# ─────────────────────────────────────────────
# Main
# ─────────────────────────────────────────────
def main():
    args = parse_args()
    log  = setup_logger(args.log_path)
    t0   = time.time()

    log.info("=" * 60)
    log.info("DÉMARRAGE ingest_airports.py")
    log.info(f"Dataset : {args.kaggle_dataset}")
    log.info(f"Cible   : {args.pg_host}:{args.pg_port}/{args.pg_db}")
    log.info("=" * 60)

    csv_path = download(args.kaggle_dataset, args.download_dir, log)
    df       = load_csv(csv_path, log)
    rows     = insert(df, args, log)

    log.info("=" * 60)
    log.info(f"SUCCÈS — {rows:,} lignes insérées en {time.time()-t0:.1f}s")
    log.info("=" * 60)


if __name__ == "__main__":
    main()
