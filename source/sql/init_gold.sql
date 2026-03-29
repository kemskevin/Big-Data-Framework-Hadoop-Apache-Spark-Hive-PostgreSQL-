-- ============================================================
-- init_gold.sql
-- Initialisation de la base gold (postgres-gold)
-- Les tables sont créées ici ; datamart.py les alimente via JDBC
-- ============================================================

-- ─────────────────────────────────────────────────────────────
-- Datamart 1 : performances mensuelles par compagnie
-- ─────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS dm_carrier_performance (
    carrier_code        VARCHAR(2)   NOT NULL,
    airline_name        VARCHAR(150),
    year_month          VARCHAR(7)   NOT NULL,
    total_flights       INTEGER,
    cancelled_flights   INTEGER,
    cancellation_rate   NUMERIC(6,3),
    avg_dep_delay_min   NUMERIC(8,3),
    avg_arr_delay_min   NUMERIC(8,3),
    pct_on_time         NUMERIC(6,3),
    total_distance_miles BIGINT,
    punctuality_rank    INTEGER,
    PRIMARY KEY (carrier_code, year_month)
);

-- ─────────────────────────────────────────────────────────────
-- Datamart 2 : trafic et performances par route
-- ─────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS dm_route_traffic (
    origin_code         VARCHAR(3)   NOT NULL,
    dest_code           VARCHAR(3)   NOT NULL,
    origin_city         VARCHAR(150),
    dest_city           VARCHAR(150),
    year_month          VARCHAR(7)   NOT NULL,
    total_flights       INTEGER,
    avg_distance_miles  NUMERIC(8,2),
    avg_arr_delay_min   NUMERIC(8,3),
    avg_air_time_min    NUMERIC(8,3),
    traffic_rank        INTEGER,
    PRIMARY KEY (origin_code, dest_code, year_month)
);

-- ─────────────────────────────────────────────────────────────
-- Datamart 3 : activité par aéroport
-- ─────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS dm_airport_activity (
    airport_code        VARCHAR(3)   NOT NULL,
    airport_name        VARCHAR(200),
    city                VARCHAR(150),
    country             VARCHAR(150),
    year_month          VARCHAR(7)   NOT NULL,
    departures          INTEGER,
    arrivals            INTEGER,
    total_movements     INTEGER,
    avg_dep_delay_min   NUMERIC(8,3),
    avg_arr_delay_min   NUMERIC(8,3),
    cancellations       INTEGER,
    hub_rank            INTEGER,
    PRIMARY KEY (airport_code, year_month)
);

-- ─────────────────────────────────────────────────────────────
-- Datamart 4 : analyse temporelle des retards
-- ─────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS dm_delay_analysis (
    year_month          VARCHAR(7)   NOT NULL,
    day_of_week         SMALLINT     NOT NULL,
    dep_hour_slot       VARCHAR(10)  NOT NULL,
    carrier_code        VARCHAR(2)   NOT NULL,
    avg_dep_delay_min   NUMERIC(8,3),
    avg_arr_delay_min   NUMERIC(8,3),
    pct_delayed         NUMERIC(6,3),
    total_flights       INTEGER,
    delay_trend_rank    INTEGER,
    PRIMARY KEY (year_month, day_of_week, dep_hour_slot, carrier_code)
);

-- Index utiles pour les requêtes API
CREATE INDEX IF NOT EXISTS idx_carrier_perf_month  ON dm_carrier_performance (year_month);
CREATE INDEX IF NOT EXISTS idx_route_traffic_month ON dm_route_traffic (year_month);
CREATE INDEX IF NOT EXISTS idx_airport_month       ON dm_airport_activity (year_month);
CREATE INDEX IF NOT EXISTS idx_delay_month         ON dm_delay_analysis (year_month);
