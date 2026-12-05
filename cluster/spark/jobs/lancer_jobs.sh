#!/bin/bash
# Activité régulière du cluster :
#   1. une seule fois : préparation du jeu de données réel Olist dans HDFS (preparer_olist.py) ;
#   2. puis toutes les INTERVALLE_JOBS secondes, un cycle de jobs Spark sur YARN (cycle.sh) :
#      ingestion d'un mois de ventes dans /data/ventes, puis rapport agrégé dans /data/rapports.
echo "Attente du démarrage du cluster (${DELAI_DEMARRAGE:-120} s)..."
sleep "${DELAI_DEMARRAGE:-120}"
until /opt/spark/bin/spark-submit --master local[2] --driver-memory 600m --name preparation-olist \
      /opt/jobs/preparer_olist.py 2>&1 | grep -v " WARN \| INFO "; [ "${PIPESTATUS[0]}" = 0 ]; do
  echo "$(date '+%F %T') | préparation d'Olist impossible (réseau ? HDFS ?) : nouvel essai dans 60 s"
  sleep 60
done
while true; do
  bash /opt/jobs/cycle.sh
  sleep "${INTERVALLE_JOBS:-300}"
done
