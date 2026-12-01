-- Migration phase 4.2 : cycle de vie des alertes (code de la règle et date de résolution)
ALTER TABLE alertes ADD COLUMN IF NOT EXISTS code TEXT;
ALTER TABLE alertes ADD COLUMN IF NOT EXISTS resolue_le TIMESTAMPTZ;
CREATE INDEX IF NOT EXISTS idx_alertes_statut ON alertes (statut, source, code);
