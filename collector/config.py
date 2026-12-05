"""Configuration du collecteur, lue depuis les variables d'environnement.

Les valeurs par défaut conviennent pour un lancement local (depuis Windows).
"""
import os

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC_METRICS = os.getenv("TOPIC_METRICS", "metrics")
INTERVALLE_SECONDES = float(os.getenv("INTERVALLE_SECONDES", "5"))
TIMEOUT_HTTP = float(os.getenv("TIMEOUT_HTTP", "3"))

# API des services du cluster surveillé
HDFS_JMX_URL = os.getenv(
    "HDFS_JMX_URL",
    "http://localhost:9870/jmx?qry=Hadoop:service=NameNode,name=FSNamesystemState",
)
YARN_METRICS_URL = os.getenv("YARN_METRICS_URL", "http://localhost:8088/ws/v1/cluster/metrics")
# Spark tourne sur YARN : ses applications sont lues dans l'API du ResourceManager
SPARK_APPS_URL = os.getenv(
    "SPARK_APPS_URL",
    "http://localhost:8088/ws/v1/cluster/apps?applicationTypes=SPARK&states=RUNNING,ACCEPTED",
)
# Applications Spark terminées (réussies ou en échec) : bilan des jobs sur une fenêtre glissante
JOBS_SPARK_URL = os.getenv(
    "JOBS_SPARK_URL",
    "http://localhost:8088/ws/v1/cluster/apps?applicationTypes=SPARK&states=FINISHED,FAILED,KILLED",
)
FENETRE_JOBS_MINUTES = float(os.getenv("FENETRE_JOBS_MINUTES", "15"))
# Volume des données du projet dans HDFS (dossier /data) et budget d'espace qui leur est alloué
DONNEES_HDFS_URL = os.getenv(
    "DONNEES_HDFS_URL",
    "http://localhost:9870/webhdfs/v1/data?op=GETCONTENTSUMMARY&user.name=hadoop",
)
BUDGET_DONNEES_MO = float(os.getenv("BUDGET_DONNEES_MO", "1024"))
REPLICATION_HDFS = int(os.getenv("REPLICATION_HDFS", "2"))   # = dfs.replication de hdfs-site.xml

# Conteneurs à ne pas surveiller : outils ponctuels (ex. l'entraînement du modèle de ML),
# qui apparaissent puis disparaissent et fausseraient les alertes. Motifs séparés par des virgules.
_IGNORES = os.getenv("CONTENEURS_IGNORES", "ml-trainer,kafka-init")
CONTENEURS_IGNORES = [m.strip() for m in _IGNORES.split(",") if m.strip()]
