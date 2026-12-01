-- Migration phase 4 : table des mesures brutes, suppression des clés primaires
-- (Kafka + Spark garantissent "au moins une fois" : un doublon ne doit pas bloquer le flux)
-- et ajout du statut des alertes.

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
CREATE INDEX IF NOT EXISTS idx_mesures_systeme ON mesures_systeme (conteneur, horodatage DESC);

ALTER TABLE metriques_services DROP CONSTRAINT IF EXISTS metriques_services_pkey;
ALTER TABLE metriques_systeme  DROP CONSTRAINT IF EXISTS metriques_systeme_pkey;
CREATE INDEX IF NOT EXISTS idx_metriques_systeme ON metriques_systeme (conteneur, fenetre_debut DESC);

ALTER TABLE alertes ADD COLUMN IF NOT EXISTS statut TEXT NOT NULL DEFAULT 'OUVERTE';
