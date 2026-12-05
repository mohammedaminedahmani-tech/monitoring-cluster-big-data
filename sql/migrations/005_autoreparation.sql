-- Phase 9 : table des actions de l'auto-réparation
CREATE TABLE IF NOT EXISTS actions_reparation (
    id          BIGSERIAL PRIMARY KEY,
    horodatage  TIMESTAMPTZ NOT NULL DEFAULT now(),
    source      TEXT NOT NULL,
    code        TEXT NOT NULL,
    conteneur   TEXT NOT NULL,
    action      TEXT NOT NULL,
    resultat    TEXT NOT NULL,
    message     TEXT
);
CREATE INDEX IF NOT EXISTS idx_actions_reparation ON actions_reparation (conteneur, horodatage DESC);
