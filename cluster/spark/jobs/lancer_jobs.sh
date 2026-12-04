#!/bin/bash
# Activité régulière du cluster : toutes les INTERVALLE_JOBS secondes, deux applications Spark
# sont soumises à YARN (elles s'exécutent sur les NodeManagers et lisent/écrivent dans HDFS) :
#   1. ingestion-ventes : génère un lot de ventes et l'écrit dans HDFS (Parquet) ;
#   2. rapport-ventes   : agrège tout l'historique et écrit un rapport dans HDFS.
INTERVALLE=${INTERVALLE_JOBS:-300}
LIGNES=${LIGNES_PAR_LOT:-500000}

echo "Attente du démarrage du cluster (${DELAI_DEMARRAGE:-120} s)..."
sleep "${DELAI_DEMARRAGE:-120}"

while true; do
  LOT=$(( $(date +%s) / INTERVALLE % 24 ))
  echo "$(date '+%F %T') | ingestion du lot $LOT ($LIGNES ventes)"
  /opt/spark/bin/spark-sql --name ingestion-ventes --hivevar lot="$LOT" --hivevar lignes="$LIGNES" \
      -f /opt/jobs/ingestion_ventes.sql > /tmp/ingestion.log 2>&1 \
    && echo "$(date '+%F %T') | ingestion terminée" \
    || { echo "$(date '+%F %T') | ÉCHEC de l'ingestion :"; tail -5 /tmp/ingestion.log; }

  /opt/spark/bin/spark-sql --name rapport-ventes -f /opt/jobs/rapport_ventes.sql > /tmp/rapport.log 2>&1 \
    && echo "$(date '+%F %T') | rapport terminé" \
    || { echo "$(date '+%F %T') | ÉCHEC du rapport :"; tail -5 /tmp/rapport.log; }

  sleep "$INTERVALLE"
done
