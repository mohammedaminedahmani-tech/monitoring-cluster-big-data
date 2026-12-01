"""Job Spark Structured Streaming du projet de monitoring.

Phase 4.1 : lit le topic Kafka `metrics`, décode les messages JSON et les enregistre dans PostgreSQL :
  - messages "systeme" -> table mesures_systeme (une ligne par conteneur et par mesure)
  - messages "service" -> table metriques_services (une ligne par métrique : format long)
"""
import logging
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (DoubleType, IntegerType, MapType, StringType,
                               StructField, StructType)

# ---------- Configuration (variables d'environnement) ----------
KAFKA = os.getenv("KAFKA_BOOTSTRAP", "mon-kafka:29092")
TOPIC = os.getenv("TOPIC_METRICS", "metrics")
PG_URL = os.getenv("POSTGRES_URL", "jdbc:postgresql://mon-postgres:5432/monitoring")
PG_PROPS = {
    "user": os.getenv("POSTGRES_USER", "monitoring"),
    "password": os.getenv("POSTGRES_PASSWORD", ""),
    "driver": "org.postgresql.Driver",
}
CHECKPOINT = os.getenv("CHECKPOINT_DIR", "/opt/checkpoint/ingestion")
INTERVALLE = os.getenv("TRIGGER_INTERVALLE", "10 seconds")

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)-7s | %(message)s")
log = logging.getLogger("streaming")

# ---------- Schéma des messages JSON envoyés par le collecteur ----------
SCHEMA = StructType([
    StructField("type", StringType()),            # "systeme" ou "service"
    StructField("horodatage", StringType()),
    # champs des messages "systeme"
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
    # champs des messages "service"
    StructField("service", StringType()),
    StructField("metriques", MapType(StringType(), DoubleType())),
])

COLONNES_SYSTEME = ["horodatage", "conteneur", "groupe", "cpu_pct", "mem_pct", "mem_mo", "mem_limite_mo",
                    "net_entree_mo", "net_sortie_mo", "disque_lu_mo", "disque_ecrit_mo", "processus"]


def ecrire(df, table):
    df.write.jdbc(PG_URL, table, mode="append", properties=PG_PROPS)


def traiter_lot(lot, numero):
    """Appelée pour chaque micro-batch : sépare les deux types de messages et les écrit en base."""
    if lot.isEmpty():
        return
    lot.persist()

    systeme = lot.filter(F.col("type") == "systeme").select(*COLONNES_SYSTEME)
    services = (lot.filter(F.col("type") == "service")
                   .select("horodatage", "service", F.explode("metriques").alias("metrique", "valeur")))

    ecrire(systeme, "mesures_systeme")
    ecrire(services, "metriques_services")
    log.info("Micro-batch %d : %d mesures système, %d métriques services écrites",
             numero, systeme.count(), services.count())
    lot.unpersist()


def main():
    spark = SparkSession.builder.appName("Monitoring-Streaming").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    messages = (spark.readStream.format("kafka")
                .option("kafka.bootstrap.servers", KAFKA)
                .option("subscribe", TOPIC)
                .option("startingOffsets", "earliest")
                .option("maxOffsetsPerTrigger", 5000)          # limite la taille d'un micro-batch
                .load()
                .select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("m"))
                .select("m.*")
                .withColumn("horodatage", F.col("horodatage").cast("timestamp")))

    requete = (messages.writeStream
               .foreachBatch(traiter_lot)
               .option("checkpointLocation", CHECKPOINT)
               .trigger(processingTime=INTERVALLE)
               .start())
    log.info("Streaming démarré : topic=%s, Kafka=%s, PostgreSQL=%s", TOPIC, KAFKA, PG_URL)
    requete.awaitTermination()


if __name__ == "__main__":
    main()
