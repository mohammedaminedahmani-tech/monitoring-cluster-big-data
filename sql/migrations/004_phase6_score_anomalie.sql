-- Migration phase 6 : score d'anomalie (modèle de ML) pour chaque fenêtre d'1 minute
ALTER TABLE metriques_systeme ADD COLUMN IF NOT EXISTS score_anomalie DOUBLE PRECISION;
