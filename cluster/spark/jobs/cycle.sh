#!/bin/bash
# UN cycle de jobs Spark sur YARN : ingestion d'un lot de ventes, puis rapport.
# Lancé par lancer_jobs.sh toutes les 5 min, et par l'auto-réparation pour relancer des jobs en échec.
[ "$$" != 1 ] && [ -w /proc/1/fd/1 ] && exec >> /proc/1/fd/1 2>&1   # journal visible avec "docker logs"
INTERVALLE=${INTERVALLE_JOBS:-300}
LIGNES=${LIGNES_PAR_LOT:-500000}
LOT=$(( $(date +%s) / INTERVALLE % 24 ))
STATUT=0

echo "$(date '+%F %T') | ingestion du lot $LOT ($LIGNES ventes)${1:+ — $1}"
/opt/spark/bin/spark-sql --name ingestion-ventes --hivevar lot="$LOT" --hivevar lignes="$LIGNES" \
    -f /opt/jobs/ingestion_ventes.sql > /tmp/ingestion.log 2>&1 \
  && echo "$(date '+%F %T') | ingestion terminée" \
  || { STATUT=1; echo "$(date '+%F %T') | ÉCHEC de l'ingestion :"; tail -5 /tmp/ingestion.log; }

/opt/spark/bin/spark-sql --name rapport-ventes -f /opt/jobs/rapport_ventes.sql > /tmp/rapport.log 2>&1 \
  && echo "$(date '+%F %T') | rapport terminé" \
  || { STATUT=1; echo "$(date '+%F %T') | ÉCHEC du rapport :"; tail -5 /tmp/rapport.log; }
exit $STATUT
