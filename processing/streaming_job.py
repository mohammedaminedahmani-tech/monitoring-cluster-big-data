"""Job Spark Structured Streaming du projet de monitoring.

Deux requêtes streaming lisent le topic Kafka `metrics` :

1. INGESTION + ÉTAT (toutes les 10 s)
   - messages "systeme" -> table mesures_systeme
   - messages "service" -> table metriques_services (format long)
   - règles d'état : service injoignable, DataNode/NodeManager/worker manquant, conteneur absent...

2. FENÊTRES (toutes les 30 s)
   - moyennes et maximums par conteneur sur des fenêtres glissantes d'1 min -> table metriques_systeme
   - règles de surcharge durable : CPU ou mémoire moyens trop élevés
"""
import logging
import os
from datetime import timedelta

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (DoubleType, IntegerType, MapType, StringType,
                               StructField, StructType, TimestampType)

from prevision import Previsions
from regles import ConfigRegles, evaluer_fenetre, evaluer_presence, evaluer_previsions, evaluer_services

# ---------- Configuration (variables d'environnement) ----------
KAFKA = os.getenv("KAFKA_BOOTSTRAP", "mon-kafka:29092")
TOPIC = os.getenv("TOPIC_METRICS", "metrics")
PG_URL = os.getenv("POSTGRES_URL", "jdbc:postgresql://mon-postgres:5432/monitoring")
PG_PROPS = {
    "user": os.getenv("POSTGRES_USER", "monitoring"),
    "password": os.getenv("POSTGRES_PASSWORD", ""),
    "driver": "org.postgresql.Driver",
}
CHECKPOINT = os.getenv("CHECKPOINT_DIR", "/opt/checkpoint")
FENETRE = os.getenv("FENETRE_DUREE", "1 minute")
GLISSEMENT = os.getenv("FENETRE_GLISSEMENT", "30 seconds")
RETARD_MAX = os.getenv("WATERMARK", "30 seconds")

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)-7s | %(message)s")
log = logging.getLogger("streaming")

CFG = ConfigRegles.depuis_env()
PREVISIONS = Previsions()     # tendances des mesures (état gardé par le driver, sur la dernière heure)
gestionnaire = None   # créé dans main() (connexion PostgreSQL + Kafka)
detection = None      # créé dans main() (modèle de détection d'anomalies)

# ---------- Schéma des messages JSON envoyés par le collecteur ----------
SCHEMA = StructType([
    StructField("type", StringType()),            # "systeme" ou "service"
    StructField("horodatage", StringType()),
    StructField("conteneur", StringType()),
    StructField("groupe", StringType()),
    StructField("cpu_pct", DoubleType()),
    StructField("mem_pct", DoubleType()),
    StructField("mem_mo", DoubleType()),
    StructField("mem_limite_mo", DoubleType()),
    StructField("net_entree_mo", DoubleType()),
    StructField("net_sortie_mo", DoubleType()),
    StructField("disque_lu_mo", DoubleType()),
    StructField("disque_ecrit_mo", DoubleType()),
    StructField("processus", IntegerType()),
    StructField("service", StringType()),
    StructField("metriques", MapType(StringType(), DoubleType())),
])

COLONNES_SYSTEME = ["horodatage", "conteneur", "groupe", "cpu_pct", "mem_pct", "mem_mo", "mem_limite_mo",
                    "net_entree_mo", "net_sortie_mo", "disque_lu_mo", "disque_ecrit_mo", "processus"]


def ecrire(df, table):
    df.write.jdbc(PG_URL, table, mode="append", properties=PG_PROPS)


# ============================================================
# Requête 1 : ingestion + règles d'état
# ============================================================
def regles_etat(systeme, services):
    """Évalue les règles d'état sur les données les plus récentes du micro-batch."""
    conditions, evaluees = [], set()

    # dernières métriques connues de chaque service
    derniers = {r["service"]: dict(r["m"] or {}) for r in
                services.groupBy("service").agg(F.max_by("metriques", "horodatage").alias("m")).collect()}
    if derniers:
        c, e = evaluer_services(derniers, CFG)
        conditions += c
        evaluees |= e

    # conteneurs vus pendant les 2 derniers cycles de collecte
    derniere = systeme.agg(F.max("horodatage")).first()[0]
    if derniere is not None:
        vus = {r["conteneur"] for r in
               systeme.filter(F.col("horodatage") >= F.lit(derniere - timedelta(seconds=8)))
                      .select("conteneur").distinct().collect()}
        c, e = evaluer_presence(vus, CFG)
        conditions += c
        evaluees |= e

    # règles prédictives : tendance du volume HDFS et de la mémoire de chaque conteneur
    if derniere is not None:
        memoires = {r["conteneur"]: r["m"] for r in
                    systeme.groupBy("conteneur").agg(F.max_by("mem_pct", "horodatage").alias("m")).collect()}
        c, e = evaluer_previsions(PREVISIONS, derniers, memoires, derniere.timestamp(), CFG)
        conditions += c
        evaluees |= e

    if evaluees:
        ouvertes, resolues = gestionnaire.synchroniser(conditions, evaluees, derniere)
        if ouvertes or resolues:
            log.info("Règles d'état : %d alerte(s) ouverte(s), %d résolue(s)", ouvertes, resolues)


def traiter_lot(lot, numero):
    if lot.isEmpty():
        return
    lot.persist()
    systeme = lot.filter(F.col("type") == "systeme").select(*COLONNES_SYSTEME)
    services = lot.filter(F.col("type") == "service").select("horodatage", "service", "metriques")

    ecrire(systeme, "mesures_systeme")
    ecrire(services.select("horodatage", "service", F.explode("metriques").alias("metrique", "valeur")),
           "metriques_services")
    log.info("Micro-batch %d : %d mesures système, %d messages services", numero, systeme.count(), services.count())

    regles_etat(systeme, services)
    lot.unpersist()


# ============================================================
# Requête 2 : fenêtres glissantes + règles de surcharge
# ============================================================
SCHEMA_FENETRES = StructType([
    StructField("fenetre_debut", TimestampType()), StructField("fenetre_fin", TimestampType()),
    StructField("conteneur", StringType()), StructField("cpu_moy", DoubleType()),
    StructField("cpu_max", DoubleType()), StructField("mem_pct_moy", DoubleType()),
    StructField("mem_pct_max", DoubleType()), StructField("mem_mo_moy", DoubleType()),
    StructField("nb_mesures", IntegerType()), StructField("score_anomalie", DoubleType()),
])


def traiter_fenetres(lot, numero):
    if lot.isEmpty():
        return
    detection.recharger_si_besoin()   # prend en compte un modèle réentraîné, sans redémarrage

    # score d'anomalie de chaque fenêtre (calcul léger, fait sur le driver)
    lignes = []
    for r in lot.orderBy("fenetre_fin").collect():
        d = r.asDict()
        d["score_anomalie"], _ = detection.scorer(d["conteneur"], d["cpu_moy"], d["cpu_max"], d["mem_pct_moy"])
        lignes.append(d)
    ecrire(lot.sparkSession.createDataFrame(lignes, SCHEMA_FENETRES), "metriques_systeme")
    log.info("Fenêtres %d : %d fenêtre(s) agrégée(s) et scorée(s)", numero, len(lignes))

    # état actuel = fenêtre la plus récente de chaque conteneur
    plus_recente = {}
    for d in lignes:
        plus_recente[d["conteneur"]] = d
    conditions, evaluees = [], set()
    for conteneur, d in plus_recente.items():
        c, e = evaluer_fenetre(conteneur, d["cpu_moy"], d["mem_pct_moy"], CFG)     # seuils fixes
        conditions += c
        evaluees |= e
        c, e, _ = detection.evaluer(conteneur, d["cpu_moy"], d["cpu_max"], d["mem_pct_moy"])  # ML
        conditions += c
        evaluees |= e
    ouvertes, resolues = gestionnaire.synchroniser(conditions, evaluees,
                                                   max(d["fenetre_fin"] for d in lignes))
    if ouvertes or resolues:
        log.info("Règles de surcharge et anomalies : %d alerte(s) ouverte(s), %d résolue(s)", ouvertes, resolues)


def main():
    global gestionnaire, detection
    from alertes import GestionnaireAlertes   # import ici : psycopg2 n'est utile que sur le driver
    from detection_ml import DetectionML
    gestionnaire = GestionnaireAlertes()
    detection = DetectionML()

    spark = SparkSession.builder.appName("Monitoring-Streaming").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    messages = (spark.readStream.format("kafka")
                .option("kafka.bootstrap.servers", KAFKA)
                .option("subscribe", TOPIC)
                .option("startingOffsets", "earliest")
                .option("maxOffsetsPerTrigger", 5000)
                .option("failOnDataLoss", "false")   # Kafka a purgé ? reprendre au plus ancien
                .load()
                .select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("m"))
                .select("m.*")
                .withColumn("horodatage", F.col("horodatage").cast("timestamp")))

    # Requête 1
    (messages.writeStream
     .queryName("ingestion")
     .foreachBatch(traiter_lot)
     .option("checkpointLocation", f"{CHECKPOINT}/ingestion")
     .trigger(processingTime="10 seconds")
     .start())

    # Requête 2 : le watermark indique jusqu'à quel retard on attend des mesures avant de clore une fenêtre
    fenetres = (messages.filter(F.col("type") == "systeme")
                .withWatermark("horodatage", RETARD_MAX)
                .groupBy(F.window("horodatage", FENETRE, GLISSEMENT), "conteneur")
                .agg(F.round(F.avg("cpu_pct"), 2).alias("cpu_moy"),
                     F.round(F.max("cpu_pct"), 2).alias("cpu_max"),
                     F.round(F.avg("mem_pct"), 2).alias("mem_pct_moy"),
                     F.round(F.max("mem_pct"), 2).alias("mem_pct_max"),
                     F.round(F.avg("mem_mo"), 2).alias("mem_mo_moy"),
                     F.count("*").cast("int").alias("nb_mesures"))
                .select(F.col("window.start").alias("fenetre_debut"), F.col("window.end").alias("fenetre_fin"),
                        "conteneur", "cpu_moy", "cpu_max", "mem_pct_moy", "mem_pct_max", "mem_mo_moy", "nb_mesures"))
    (fenetres.writeStream
     .queryName("fenetres")
     .outputMode("append")
     .foreachBatch(traiter_fenetres)
     .option("checkpointLocation", f"{CHECKPOINT}/fenetres")
     .trigger(processingTime="30 seconds")
     .start())

    log.info("Streaming démarré : topic=%s, Kafka=%s, conteneurs attendus=%s", TOPIC, KAFKA, CFG.conteneurs_attendus)
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
