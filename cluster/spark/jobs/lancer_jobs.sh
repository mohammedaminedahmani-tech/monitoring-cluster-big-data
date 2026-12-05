#!/bin/bash
# Activité régulière du cluster : toutes les INTERVALLE_JOBS secondes, un cycle de jobs Spark (cycle.sh)
# est soumis à YARN : ingestion d'un lot de ventes dans HDFS, puis rapport agrégé dans HDFS.
echo "Attente du démarrage du cluster (${DELAI_DEMARRAGE:-120} s)..."
sleep "${DELAI_DEMARRAGE:-120}"
while true; do
  bash /opt/jobs/cycle.sh
  sleep "${INTERVALLE_JOBS:-300}"
done
