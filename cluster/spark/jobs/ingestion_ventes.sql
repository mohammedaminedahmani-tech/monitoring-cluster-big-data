-- Job 1 : ingestion d'un mois de ventes RÉELLES (Olist) dans la zone de travail /data/ventes (Parquet).
-- Chaque cycle « rejoue » un mois : lot=0 -> janvier 2017, ..., lot=19 -> août 2018 (rotation sur 20 mois).
-- copies > 1 multiplie les lignes : simulation d'un pic de charge (démo de la prévision de saturation).
INSERT OVERWRITE DIRECTORY 'hdfs://namenode:9000/data/ventes/lot=${lot}'
USING parquet
SELECT v.*, c.id AS copie, uuid() AS id_ingestion   -- identifiant technique de chaque ligne ingérée
FROM parquet.`hdfs://namenode:9000/olist/commandes` v
CROSS JOIN range(${copies}) c
WHERE v.mois = '${mois}';
