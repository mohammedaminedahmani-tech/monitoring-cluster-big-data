-- Schéma de la base de monitoring (exécuté automatiquement au premier démarrage de PostgreSQL)

-- Métriques système agrégées par fenêtre de temps (une ligne par conteneur et par fenêtre)
CREATE TABLE IF NOT EXISTS metriques_systeme (
    fenetre_debut  TIMESTAMPTZ      NOT NULL,
    fenetre_fin    TIMESTAMPTZ      NOT NULL,
    conteneur      TEXT             NOT NULL,
    cpu_moy        DOUBLE PRECISION,
    cpu_max        DOUBLE PRECISION,
    mem_pct_moy    DOUBLE PRECISION,
    mem_pct_max    DOUBLE PRECISION,
    mem_mo_moy     DOUBLE PRECISION,
    nb_mesures     INTEGER,
    PRIMARY KEY (fenetre_debut, conteneur)
);

-- Métriques des services Big Data (format long : une ligne par métrique)
CREATE TABLE IF NOT EXISTS metriques_services (
    horodatage  TIMESTAMPTZ       NOT NULL,
    service     TEXT              NOT NULL,   -- hdfs, yarn, spark
    metrique    TEXT              NOT NULL,   -- ex. NumLiveDataNodes
    valeur      DOUBLE PRECISION,
    PRIMARY KEY (horodatage, service, metrique)
);

-- Alertes générées par les règles et par la détection d'anomalies
CREATE TABLE IF NOT EXISTS alertes (
    id          BIGSERIAL PRIMARY KEY,
    horodatage  TIMESTAMPTZ       NOT NULL,
    niveau      TEXT              NOT NULL,   -- INFO, AVERTISSEMENT, CRITIQUE
    source      TEXT              NOT NULL,   -- conteneur ou service concerné
    type        TEXT              NOT NULL,   -- regle ou anomalie
    message     TEXT              NOT NULL,
    valeur      DOUBLE PRECISION,
    seuil       DOUBLE PRECISION
);

CREATE INDEX IF NOT EXISTS idx_metriques_services_service ON metriques_services (service, metrique, horodatage);
CREATE INDEX IF NOT EXISTS idx_alertes_horodatage ON alertes (horodatage DESC);