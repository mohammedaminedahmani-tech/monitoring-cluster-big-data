-- Schéma de la base de monitoring (exécuté automatiquement au premier démarrage de PostgreSQL)
-- Version à jour : intègre les migrations de sql/migrations/.

-- Mesures système brutes (une ligne par conteneur et par mesure, toutes les 5 s)
CREATE TABLE IF NOT EXISTS mesures_systeme (
    horodatage       TIMESTAMPTZ      NOT NULL,
    conteneur        TEXT             NOT NULL,
    groupe           TEXT,
    cpu_pct          DOUBLE PRECISION,
    mem_pct          DOUBLE PRECISION,
    mem_mo           DOUBLE PRECISION,
    mem_limite_mo    DOUBLE PRECISION,
    net_entree_mo    DOUBLE PRECISION,
    net_sortie_mo    DOUBLE PRECISION,
    disque_lu_mo     DOUBLE PRECISION,
    disque_ecrit_mo  DOUBLE PRECISION,
    processus        INTEGER
);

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
    score_anomalie DOUBLE PRECISION              -- score du modèle de ML (> 1 = anomalie)
);

-- Métriques des services Big Data (format long : une ligne par métrique)
CREATE TABLE IF NOT EXISTS metriques_services (
    horodatage  TIMESTAMPTZ       NOT NULL,
    service     TEXT              NOT NULL,   -- hdfs, yarn, spark
    metrique    TEXT              NOT NULL,   -- ex. datanodes_vivants
    valeur      DOUBLE PRECISION
);

-- Alertes générées par les règles et par la détection d'anomalies
CREATE TABLE IF NOT EXISTS alertes (
    id          BIGSERIAL PRIMARY KEY,
    horodatage  TIMESTAMPTZ       NOT NULL,
    niveau      TEXT              NOT NULL,   -- INFO, AVERTISSEMENT, CRITIQUE
    source      TEXT              NOT NULL,   -- conteneur ou service concerné
    type        TEXT              NOT NULL,   -- regle ou anomalie
    code        TEXT,                         -- identifiant de la règle (ex. conteneur_absent)
    message     TEXT              NOT NULL,
    valeur      DOUBLE PRECISION,
    seuil       DOUBLE PRECISION,
    statut      TEXT              NOT NULL DEFAULT 'OUVERTE',  -- OUVERTE ou RESOLUE
    resolue_le  TIMESTAMPTZ
);

-- Actions de l'auto-réparation (créée aussi par le service lui-même si elle n'existe pas)
CREATE TABLE IF NOT EXISTS actions_reparation (
    id          BIGSERIAL PRIMARY KEY,
    horodatage  TIMESTAMPTZ NOT NULL DEFAULT now(),
    source      TEXT NOT NULL,       -- source de l'alerte (conteneur ou service)
    code        TEXT NOT NULL,       -- code de l'alerte (ex. conteneur_absent)
    conteneur   TEXT NOT NULL,       -- conteneur sur lequel on agit
    action      TEXT NOT NULL,       -- start, restart ou abandon
    resultat    TEXT NOT NULL,       -- SUCCES, ECHEC ou ABANDON
    message     TEXT
);

CREATE INDEX IF NOT EXISTS idx_actions_reparation ON actions_reparation (conteneur, horodatage DESC);
CREATE INDEX IF NOT EXISTS idx_mesures_systeme ON mesures_systeme (conteneur, horodatage DESC);
CREATE INDEX IF NOT EXISTS idx_metriques_systeme ON metriques_systeme (conteneur, fenetre_debut DESC);
CREATE INDEX IF NOT EXISTS idx_metriques_services_service ON metriques_services (service, metrique, horodatage);
CREATE INDEX IF NOT EXISTS idx_alertes_horodatage ON alertes (horodatage DESC);
CREATE INDEX IF NOT EXISTS idx_alertes_statut ON alertes (statut, source, code);
