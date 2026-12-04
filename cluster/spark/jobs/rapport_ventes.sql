-- Job 2 : rapport analytique sur tout l'historique des ventes présent dans HDFS
-- (chiffre d'affaires, nombre de commandes et panier moyen par ville et par catégorie).
INSERT OVERWRITE DIRECTORY 'hdfs://namenode:9000/data/rapports/ventes_par_ville_et_categorie'
USING parquet
SELECT
  ville,
  categorie,
  count(*)                                AS commandes,
  round(sum(montant * quantite), 2)       AS chiffre_affaires,
  round(avg(montant), 2)                  AS panier_moyen
FROM parquet.`hdfs://namenode:9000/data/ventes`
GROUP BY ville, categorie;
