"""Entraînement du modèle de détection d'anomalies (Spark batch + MLlib).

Lancement (dans le conteneur du processeur Spark) :
  spark-submit --packages org.postgresql:postgresql:42.7.4 /opt/ml/entrainement.py

Étapes :
  1. lire l'historique des fenêtres d'1 minute (table metriques_systeme) ;
  2. calculer le PROFIL de chaque conteneur : médiane et MAD (variation habituelle) ;
  3. transformer chaque fenêtre en ÉCARTS au profil de son conteneur ;
  4. entraîner un KMEANS sur ces écarts (choix de k par le score de silhouette) ; les groupes
     trop petits (états rares : redémarrages, pannes) ne sont pas gardés comme référence ;
  5. fixer le seuil d'anomalie de chaque conteneur (règle de Tukey sur ses distances au centre le plus proche) ;
  6. sauvegarder le modèle (JSON pour le streaming + modèle MLlib).
"""
import json
import os
from datetime import datetime, timezone

import numpy as np
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

INDICATEURS = ["cpu_moy", "cpu_max", "mem_pct_moy"]
# Échelle minimale (en points de %) : évite qu'une variation infime sur un conteneur très stable
# soit vue comme une anomalie (par ex. 0,4 % -> 0,6 % de CPU).
ECHELLE_MIN = {"cpu_moy": 2.0, "cpu_max": 5.0, "mem_pct_moy": 1.0}
CENTILE_SEUIL = 0.995
SEUIL_MIN = 3.0   # un conteneur très stable ne doit pas alerter pour un écart de moins de 3 "échelles"
K_CANDIDATS = [2, 3, 4, 5, 6]
PART_MIN_GROUPE = 0.02   # un groupe KMeans doit contenir au moins 2 % des fenêtres pour être "normal"

PG_URL = os.getenv("POSTGRES_URL", "jdbc:postgresql://mon-postgres:5432/monitoring")
PG_PROPS = {"user": os.getenv("POSTGRES_USER", "monitoring"),
            "password": os.getenv("POSTGRES_PASSWORD", ""),
            "driver": "org.postgresql.Driver"}
DOSSIER = os.getenv("DOSSIER_MODELES", "/opt/modeles")
# Apprendre seulement le comportement RÉCENT du cluster (0 = tout l'historique) : quand le cluster change
# (ex. passage à Spark sur YARN), l'ancien comportement ne doit plus servir de référence.
HEURES = float(os.getenv("ENTRAINEMENT_HEURES", "24"))


def calculer_profils(df):
    """Médiane et MAD (écart absolu médian) de chaque indicateur, par conteneur."""
    medianes = df.groupBy("conteneur").agg(
        *[F.percentile_approx(i, 0.5).alias(f"med_{i}") for i in INDICATEURS])
    avec_med = df.join(medianes, "conteneur")
    mads = avec_med.groupBy("conteneur").agg(
        *[F.percentile_approx(F.abs(F.col(i) - F.col(f"med_{i}")), 0.5).alias(f"mad_{i}") for i in INDICATEURS],
        F.count("*").alias("nb"))
    profils = {}
    for r in medianes.join(mads, "conteneur").collect():
        profils[r["conteneur"]] = {
            i: {"mediane": float(r[f"med_{i}"]),
                # 1,4826 x MAD = écart-type équivalent pour une loi normale, avec un plancher
                "echelle": float(max(1.4826 * r[f"mad_{i}"], ECHELLE_MIN[i]))}
            for i in INDICATEURS}
        profils[r["conteneur"]]["nb_fenetres"] = int(r["nb"])
    return profils


def ajouter_ecarts(df, profils):
    """Ajoute les colonnes e_<indicateur> = (valeur - médiane) / échelle du conteneur."""
    lignes = [(c, *[p[i][k] for i in INDICATEURS for k in ("mediane", "echelle")]) for c, p in profils.items()]
    colonnes = ["conteneur"] + [f"{k}_{i}" for i in INDICATEURS for k in ("med", "ech")]
    table = df.sparkSession.createDataFrame(lignes, colonnes)
    out = df.join(table, "conteneur")
    for i in INDICATEURS:
        out = out.withColumn(f"e_{i}", (F.col(i) - F.col(f"med_{i}")) / F.col(f"ech_{i}"))
    return VectorAssembler(inputCols=[f"e_{i}" for i in INDICATEURS], outputCol="features").transform(out)


def entrainer(df):
    """Entraîne le modèle et retourne (modèle JSON, modèle KMeans MLlib, rapport)."""
    df = df.dropna(subset=INDICATEURS + ["conteneur"])
    profils = calculer_profils(df)
    donnees = ajouter_ecarts(df, profils).select("conteneur", "fenetre_fin", "features").cache()

    # choix de k : celui qui donne le meilleur score de silhouette (groupes bien séparés)
    evaluateur = ClusteringEvaluator(featuresCol="features", metricName="silhouette")
    resultats = []
    for k in K_CANDIDATS:
        m = KMeans(k=k, seed=42, featuresCol="features").fit(donnees)
        resultats.append((evaluateur.evaluate(m.transform(donnees)), k, m))
    silhouette, k, kmeans = max(resultats, key=lambda x: x[0])

    # Les groupes trop petits (< 2 % des fenêtres) sont des ÉTATS RARES (pics de redémarrage,
    # tests de panne...) : ce ne sont pas des comportements normaux, on ne les garde pas comme référence.
    tailles = kmeans.summary.clusterSizes
    tous_centres = np.array([c.tolist() for c in kmeans.clusterCenters()])
    normaux = [i for i, t in enumerate(tailles) if t >= PART_MIN_GROUPE * sum(tailles)]
    centres = tous_centres[normaux]

    # distance de chaque fenêtre au centre "normal" le plus proche
    lignes = donnees.select("conteneur", "features").collect()
    noms = np.array([r["conteneur"] for r in lignes])
    vecteurs = np.array([r["features"].toArray() for r in lignes])
    distances = np.min(np.linalg.norm(vecteurs[:, None, :] - centres[None, :, :], axis=2), axis=1)

    # Seuil PROPRE À CHAQUE CONTENEUR, calculé avec la règle de Tukey : Q3 + 3 x (Q3 - Q1).
    # Contrairement à un centile, cette règle n'est pas faussée par les quelques pics rares de
    # l'historique (redémarrages, tests de panne) : un conteneur calme garde un seuil bas,
    # un conteneur naturellement agité (Kafka) obtient un seuil plus haut.
    seuil = float(np.quantile(distances, CENTILE_SEUIL))
    seuils = {}
    for c in profils:
        d = distances[noms == c]
        q1, q3 = np.quantile(d, 0.25), np.quantile(d, 0.75)
        seuils[c] = round(float(max(q3 + 3 * (q3 - q1), SEUIL_MIN)), 4)
    hors_seuil = int(sum((distances[noms == c] > s).sum() for c, s in seuils.items()))

    modele = {
        "version": 1,
        "entraine_le": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "indicateurs": INDICATEURS,
        "nb_fenetres": int(len(vecteurs)),
        "k": int(k),
        "silhouette": round(float(silhouette), 4),
        "centile_seuil": CENTILE_SEUIL,
        "seuil_distance": round(seuil, 4),
        "seuils_conteneurs": seuils,
        "taille_groupes": [int(t) for t in tailles],
        "groupes_normaux": normaux,
        "centres": centres.round(4).tolist(),
        "profils": profils,
    }
    rapport = {"silhouettes": {kk: round(s, 4) for s, kk, _ in resultats},
               "anomalies_apprentissage": hors_seuil}
    return modele, kmeans, rapport


def main():
    spark = SparkSession.builder.appName("Monitoring-Entrainement-Anomalies").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    historique = spark.read.jdbc(PG_URL, "metriques_systeme", properties=PG_PROPS)
    if HEURES > 0:
        debut = F.expr(f"current_timestamp() - INTERVAL {int(HEURES * 60)} MINUTES")
        historique = historique.where(F.col("fenetre_fin") >= debut)
    periode = f"{HEURES:g} dernières heures" if HEURES > 0 else "tout l'historique"
    print(f"\nHistorique ({periode}) : {historique.count()} fenêtres d'1 minute")

    modele, kmeans, rapport = entrainer(historique)

    os.makedirs(DOSSIER, exist_ok=True)
    with open(f"{DOSSIER}/modele_anomalies.json", "w", encoding="utf-8") as f:
        json.dump(modele, f, ensure_ascii=False, indent=2)
    kmeans.write().overwrite().save(f"{DOSSIER}/kmeans")

    print("\n===== Modèle entraîné =====")
    print(f"Fenêtres utilisées      : {modele['nb_fenetres']}")
    print(f"Silhouette selon k      : {rapport['silhouettes']}")
    print(f"k retenu                : {modele['k']} (silhouette {modele['silhouette']})")
    print(f"Taille des groupes      : {modele['taille_groupes']} -> groupes normaux : {modele['groupes_normaux']}")
    print(f"Seuil global (référence): {modele['seuil_distance']} (centile {CENTILE_SEUIL * 100:.1f} %)")
    pct = 100 * rapport['anomalies_apprentissage'] / modele['nb_fenetres']
    print(f"Fenêtres hors seuil     : {rapport['anomalies_apprentissage']} ({pct:.1f} % : pics de l'historique)")
    print("\n===== Profil habituel des conteneurs (médianes) =====")
    print(f"{'conteneur':<26}{'CPU moy %':>10}{'CPU max %':>11}{'RAM %':>8}{'fenêtres':>10}{'seuil':>8}")
    for c, p in sorted(modele["profils"].items()):
        print(f"{c:<26}{p['cpu_moy']['mediane']:>10.2f}{p['cpu_max']['mediane']:>11.2f}"
              f"{p['mem_pct_moy']['mediane']:>8.2f}{p['nb_fenetres']:>10}{modele['seuils_conteneurs'][c]:>8.2f}")
    print(f"\nModèle sauvegardé dans {DOSSIER}/modele_anomalies.json et {DOSSIER}/kmeans")
    spark.stop()


if __name__ == "__main__":
    main()
