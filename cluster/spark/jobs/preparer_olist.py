"""Préparation (une seule fois) du jeu de données réel Olist dans HDFS.

Olist : place de marché brésilienne, environ 100 000 commandes réelles (anonymisées) de 2016 à 2018.
Source : https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce (licence CC BY-NC-SA 4.0),
téléchargé depuis une copie GitHub figée sur un commit précis (le contenu ne peut pas changer).

Étapes (lac de données en deux zones) :
  1. téléchargement des 8 fichiers CSV ;
  2. zone BRUTE   : copie telle quelle dans HDFS (/olist/brut/<table>.csv) ;
  3. zone RAFFINÉE : jointure des tables -> une ligne par article vendu, enrichie (client, produit,
     paiement, livraison, avis) -> Parquet dans HDFS (/olist/commandes), partitionné par mois d'achat.
Si /olist/commandes existe déjà, rien n'est refait (le script peut être lancé à chaque démarrage).
Au premier chargement, les anciennes données simulées (/data/ventes, /data/rapports) sont supprimées.

Lancement (dans spark-client) : spark-submit --master local[2] /opt/jobs/preparer_olist.py
"""
import os
import urllib.request

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

SOURCE = os.getenv(
    "OLIST_SOURCE",
    "https://raw.githubusercontent.com/spdrio/Brazilian-E-Commerce-Public-Dataset-by-Olist/"
    "fa0cc6d1aff713d3c8b9a1e633b56889881848bf/files")
TABLES = {
    "commandes": "olist_orders_dataset.csv",
    "articles": "olist_order_items_dataset.csv",
    "clients": "olist_customers_dataset.csv",
    "produits": "olist_products_dataset.csv",
    "paiements": "olist_order_payments_dataset.csv",
    "avis": "olist_order_reviews_dataset.csv",
    "vendeurs": "olist_sellers_dataset.csv",
    "categories": "product_category_name_translation.csv",
}
HDFS = os.getenv("HDFS_URL", "hdfs://namenode:9000")
BRUT, RAFFINE = f"{HDFS}/olist/brut", f"{HDFS}/olist/commandes"
LOCAL = "/tmp/olist"


def main():
    spark = SparkSession.builder.appName("preparation-olist").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    jvm = spark._jvm
    fs = jvm.org.apache.hadoop.fs.FileSystem.get(jvm.java.net.URI(HDFS), spark._jsc.hadoopConfiguration())
    if fs.exists(jvm.org.apache.hadoop.fs.Path(f"{RAFFINE}/_SUCCESS")):
        print("Olist déjà présent dans HDFS : rien à faire")
        return

    # 1-2. téléchargement puis zone brute
    os.makedirs(LOCAL, exist_ok=True)
    for table, fichier in TABLES.items():
        chemin = f"{LOCAL}/{fichier}"
        if not os.path.exists(chemin):
            print(f"Téléchargement de {fichier}...")
            urllib.request.urlretrieve(f"{SOURCE}/{fichier}", chemin)
        fs.copyFromLocalFile(False, True, jvm.org.apache.hadoop.fs.Path(chemin),
                             jvm.org.apache.hadoop.fs.Path(f"{BRUT}/{table}.csv"))

    def lire(table):
        return (spark.read.option("header", True).option("multiLine", True).option("escape", '"')
                .csv(f"{BRUT}/{table}.csv"))

    # 3. zone raffinée : une ligne par article vendu
    commandes = lire("commandes").select(
        "order_id", "customer_id", F.col("order_status").alias("statut"),
        F.to_timestamp("order_purchase_timestamp").alias("date_achat"),
        F.to_timestamp("order_delivered_customer_date").alias("date_livraison"),
        F.to_timestamp("order_estimated_delivery_date").alias("date_livraison_prevue"))
    clients = lire("clients").select("customer_id", F.col("customer_city").alias("ville_client"),
                                     F.col("customer_state").alias("etat_client"))
    categories = F.coalesce(F.col("product_category_name_english"), F.col("product_category_name"),
                            F.lit("inconnue"))
    produits = (lire("produits").join(lire("categories"), "product_category_name", "left")
                .select("product_id", categories.alias("categorie")))
    vendeurs = lire("vendeurs").select("seller_id", F.col("seller_state").alias("etat_vendeur"))
    paiements = lire("paiements").groupBy("order_id").agg(
        F.first("payment_type").alias("moyen_paiement"),
        F.max(F.col("payment_installments").cast("int")).alias("mensualites"))
    avis = lire("avis").groupBy("order_id").agg(F.avg(F.col("review_score").cast("int")).alias("note_client"))
    articles = lire("articles").select(
        "order_id", "product_id", "seller_id",
        F.col("price").cast("double").alias("prix"), F.col("freight_value").cast("double").alias("frais_port"))

    table = (articles.join(commandes, "order_id").join(clients, "customer_id")
             .join(produits, "product_id", "left").join(vendeurs, "seller_id", "left")
             .join(paiements, "order_id", "left").join(avis, "order_id", "left")
             .withColumn("delai_livraison_j",
                         F.round((F.unix_timestamp("date_livraison") - F.unix_timestamp("date_achat")) / 86400, 1))
             .withColumn("en_retard", F.col("date_livraison") > F.col("date_livraison_prevue"))
             .withColumn("mois", F.date_format("date_achat", "yyyy-MM"))
             .drop("customer_id", "product_id", "seller_id"))
    for ancien in ("/data/ventes", "/data/rapports"):      # anciennes ventes simulées (autre schéma)
        fs.delete(jvm.org.apache.hadoop.fs.Path(f"{HDFS}{ancien}"), True)
    table.repartition("mois").write.mode("overwrite").partitionBy("mois").parquet(RAFFINE)

    resume = spark.read.parquet(RAFFINE)
    print(f"Olist prêt : {resume.count()} articles vendus, {resume.select('order_id').distinct().count()} "
          f"commandes, de {resume.agg(F.min('mois')).first()[0]} à {resume.agg(F.max('mois')).first()[0]}")
    spark.stop()


if __name__ == "__main__":
    main()
