-- ============================================================
-- init_source.sql
-- Initialisation de postgres-source (DB: airports_raw)
-- Exécuté automatiquement au démarrage du conteneur
-- ============================================================

CREATE TABLE IF NOT EXISTS airports_raw (
    airport_id   INTEGER,
    name         TEXT,
    city         TEXT,
    country      TEXT,
    iata         VARCHAR(10),
    icao         VARCHAR(10),
    latitude     TEXT,
    longitude    TEXT,
    altitude     TEXT,
    timezone     TEXT,
    dst          TEXT,
    tz           TEXT,
    type         TEXT,
    source       TEXT
);

CREATE INDEX IF NOT EXISTS idx_airports_iata    ON airports_raw (iata);
CREATE INDEX IF NOT EXISTS idx_airports_country ON airports_raw (country);

CREATE TABLE IF NOT EXISTS ingestion_log (
    id              SERIAL PRIMARY KEY,
    ingestion_date  TIMESTAMP DEFAULT NOW(),
    dataset         VARCHAR(50),
    rows_inserted   BIGINT,
    source_slug     TEXT,
    status          VARCHAR(20)
);
