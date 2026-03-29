"""
ingest_airlines.py
------------------
Script Python (sans Spark) :
  1. Télécharge le dataset OpenFlights Airlines via l'API Kaggle
  2. Extrait le CSV dans ./source/data/airlines.csv
     (ce dossier est monté dans spark-master:/source/data → disponible pour feeder.py)
  3. Écrit un log dans /opt/pipeline/logs/

Usage (depuis la machine locale) :
  python source/ingest_airlines.py \
    --output-dir ./source/data \
    --log-path   ./pipeline/logs
"""

import os
import sys
import zipfile
import logging
import argparse
import time
import shutil
from pathlib import Path

import kaggle


# ─────────────────────────────────────────────
# Logger
# ─────────────────────────────────────────────
def setup_logger(log_path: str) -> logging.Logger:
    Path(log_path).mkdir(parents=True, exist_ok=True)
    log_file = os.path.join(log_path, "ingest_airlines.log.txt")
    logger = logging.getLogger("ingest_airlines")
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
    p = argparse.ArgumentParser(description="Ingest Airlines Kaggle → CSV local")
    p.add_argument("--kaggle-dataset", default="open-flights/airline-database")
    p.add_argument("--download-dir",   default="/tmp/kaggle_airlines")
    p.add_argument("--output-dir",     default="./source/data",
                   help="Dossier de sortie du CSV (monté dans spark-master:/source/data)")
    p.add_argument("--output-filename", default="airlines.csv")
    p.add_argument("--log-path",       default="./pipeline/logs")
    return p.parse_args()


# ─────────────────────────────────────────────
# Download + extraction
# ─────────────────────────────────────────────
def download_and_extract(args, log) -> str:
    dest = args.download_dir
    Path(dest).mkdir(parents=True, exist_ok=True)

    log.info(f"Téléchargement Kaggle : {args.kaggle_dataset}")
    kaggle.api.authenticate()
    kaggle.api.dataset_download_files(
        args.kaggle_dataset, path=dest, unzip=False, quiet=False
    )

    zips = list(Path(dest).glob("*.zip"))
    if not zips:
        raise FileNotFoundError(f"Aucun ZIP dans {dest}")

    log.info(f"Extraction : {zips[0]}")
    with zipfile.ZipFile(zips[0]) as zf:
        log.info(f"Contenu ZIP : {zf.namelist()}")
        zf.extractall(dest)

    # Chercher le CSV extrait
    csvs = list(Path(dest).glob("**/*.csv"))
    if not csvs:
        csvs = list(Path(dest).glob("**/*.dat"))
    if not csvs:
        raise FileNotFoundError(f"Aucun fichier CSV/DAT trouvé dans {dest}")

    log.info(f"Fichier source : {csvs[0]}")
    return str(csvs[0])


# ─────────────────────────────────────────────
# Copie vers source/data/
# ─────────────────────────────────────────────
def copy_to_output(src: str, args, log) -> str:
    Path(args.output_dir).mkdir(parents=True, exist_ok=True)
    dest_path = os.path.join(args.output_dir, args.output_filename)
    shutil.copy2(src, dest_path)
    size_mb = Path(dest_path).stat().st_size / 1e6
    log.info(f"Fichier copié → {dest_path} ({size_mb:.2f} Mo)")
    return dest_path


# ─────────────────────────────────────────────
# Comptage lignes
# ─────────────────────────────────────────────
def count_lines(path: str, log) -> int:
    with open(path, "r", encoding="utf-8", errors="replace") as f:
        count = sum(1 for _ in f)
    log.info(f"Nombre de lignes dans {Path(path).name} : {count:,}")
    return count


# ─────────────────────────────────────────────
# Main
# ─────────────────────────────────────────────
def main():
    args = parse_args()
    log  = setup_logger(args.log_path)
    t0   = time.time()

    log.info("=" * 60)
    log.info("DÉMARRAGE ingest_airlines.py")
    log.info(f"Dataset  : {args.kaggle_dataset}")
    log.info(f"Sortie   : {args.output_dir}/{args.output_filename}")
    log.info("=" * 60)

    csv_src  = download_and_extract(args, log)
    csv_dest = copy_to_output(csv_src, args, log)
    rows     = count_lines(csv_dest, log)

    log.info("=" * 60)
    log.info(f"SUCCÈS — Airlines CSV prêt ({rows:,} lignes) en {time.time()-t0:.1f}s")
    log.info(f"Disponible pour feeder.py : /source/data/{args.output_filename}")
    log.info("=" * 60)


if __name__ == "__main__":
    main()
