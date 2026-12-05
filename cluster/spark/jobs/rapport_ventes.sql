-- Job 2 : rapport analytique sur tous les mois présents dans /data/ventes (données réelles Olist) :
-- par état brésilien du client et par catégorie de produit.
INSERT OVERWRITE DIRECTORY 'hdfs://namenode:9000/data/rapports/ventes_par_etat_et_categorie'
USING parquet
SELECT
  etat_client,
  categorie,
  count(DISTINCT order_id)                          AS commandes,
  round(sum(prix), 2)                               AS chiffre_affaires,
  round(avg(prix), 2)                               AS prix_moyen,
  round(avg(delai_livraison_j), 1)                  AS delai_livraison_moyen_j,
  round(100 * avg(cast(en_retard AS INT)), 1)       AS taux_retard_pct,
  round(avg(note_client), 2)                        AS note_moyenne
FROM parquet.`hdfs://namenode:9000/data/ventes`
WHERE copie = 0                                     -- ignore les copies d'un pic de charge simulé
GROUP BY etat_client, categorie;
