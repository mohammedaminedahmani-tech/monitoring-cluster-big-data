-- Job 1 : ingestion d'un lot de ventes simulées dans HDFS (format Parquet).
-- Le lot est écrit dans un "emplacement tournant" (lot=0..23) : l'historique couvre les 24 derniers lots
-- et l'espace HDFS utilisé reste borné.
INSERT OVERWRITE DIRECTORY 'hdfs://namenode:9000/data/ventes/lot=${lot}'
USING parquet
SELECT
  id                                                                                       AS commande_id,
  current_timestamp()                                                                      AS horodatage,
  element_at(array('electronique', 'livres', 'maison', 'sport', 'mode', 'alimentation'),
             cast(rand() * 6 AS INT) + 1)                                                  AS categorie,
  element_at(array('Fes', 'Rabat', 'Casablanca', 'Marrakech', 'Tanger', 'Agadir'),
             cast(rand() * 6 AS INT) + 1)                                                  AS ville,
  round(5 + rand() * 495, 2)                                                               AS montant,
  cast(1 + rand() * 5 AS INT)                                                              AS quantite
FROM range(${lignes});
