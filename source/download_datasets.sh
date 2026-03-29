#!/bin/bash
# =============================================================
# download_datasets.sh
# Télécharge les datasets DS2 (airports) et DS3 (airlines)
# via Kaggle CLI et les place dans ./source/data/
#
# Prérequis :
#   - kaggle CLI installé : pip install kaggle
#   - ~/.kaggle/kaggle.json configuré
#
# Usage :
#   chmod +x source/download_datasets.sh
#   ./source/download_datasets.sh
# =============================================================

set -e

DATA_DIR="./source/data"
mkdir -p "$DATA_DIR"

echo "============================================="
echo "Téléchargement DS2 — Airports (OpenFlights)"
echo "============================================="
kaggle datasets download \
  -d divyanshrai/openflights-airports-database-2017 \
  -p "$DATA_DIR" \
  --unzip

# Le fichier extrait s'appelle airports.csv ou airport.csv selon le dataset
# On normalise le nom
if [ -f "$DATA_DIR/airport.csv" ]; then
  mv "$DATA_DIR/airport.csv" "$DATA_DIR/airports.csv"
  echo "Renommé : airport.csv → airports.csv"
fi

echo "DS2 airports prêt : $DATA_DIR/airports.csv"
echo ""

echo "============================================="
echo "Vérification du contenu airports.csv"
echo "============================================="
head -3 "$DATA_DIR/airports.csv"
echo "Nombre de lignes : $(wc -l < "$DATA_DIR/airports.csv")"
echo ""

echo "============================================="
echo "Téléchargement DS3 — Airlines (OpenFlights)"
echo "============================================="
kaggle datasets download \
  -d open-flights/airline-database \
  -p "$DATA_DIR" \
  --unzip

# Normalisation du nom
if [ -f "$DATA_DIR/airlines.dat" ]; then
  mv "$DATA_DIR/airlines.dat" "$DATA_DIR/airlines.csv"
  echo "Renommé : airlines.dat → airlines.csv"
fi

echo "DS3 airlines prêt : $DATA_DIR/airlines.csv"
echo ""

echo "============================================="
echo "Vérification du contenu airlines.csv"
echo "============================================="
head -3 "$DATA_DIR/airlines.csv"
echo "Nombre de lignes : $(wc -l < "$DATA_DIR/airlines.csv")"
echo ""

echo "============================================="
echo "RÉSUMÉ — fichiers dans $DATA_DIR"
echo "============================================="
ls -lh "$DATA_DIR"/*.csv 2>/dev/null || echo "Aucun CSV trouvé"

echo ""
echo "Terminé. Lance maintenant :"
echo "  docker-compose up -d"
echo "  python source/ingest_flights.py --pg-host localhost --pg-port 5433"
