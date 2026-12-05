#!/bin/bash
# UN cycle de jobs Spark sur YARN : ingestion d'un mois de ventes réelles (Olist), puis rapport.
# Lancé par lancer_jobs.sh toutes les 5 min, et par l'auto-réparation pour relancer des jobs en échec.
[ "$$" != 1 ] && [ -w /proc/1/fd/1 ] && exec >> /proc/1/fd/1 2>&1   # journal visible avec "docker logs"
INTERVALLE=${INTERVALLE_JOBS:-300}
NB_MOIS=${NB_MOIS:-20}                                  # janvier 2017 -> août 2018 : mois complets
LOT=$(( $(date +%s) / INTERVALLE % NB_MOIS ))
MOIS=$(date -d "2017-01-01 +$LOT month" +%Y-%m)
STATUT=0

echo "$(date '+%F %T') | ingestion du lot $LOT (ventes Olist de $MOIS)${1:+ — $1}"
/opt/spark/bin/spark-sql --name ingestion-ventes --hivevar lot="$LOT" --hivevar mois="$MOIS" \
    --hivevar copies=1 -f /opt/jobs/ingestion_ventes.sql > /tmp/ingestion.log 2>&1 \
  && echo "$(date '+%F %T') | ingestion terminée" \
  || { STATUT=1; echo "$(date '+%F %T') | ÉCHEC de l'ingestion :"; tail -5 /tmp/ingestion.log; }

/opt/spark/bin/spark-sql --name rapport-ventes -f /opt/jobs/rapport_ventes.sql > /tmp/rapport.log 2>&1 \
  && echo "$(date '+%F %T') | rapport terminé" \
  || { STATUT=1; echo "$(date '+%F %T') | ÉCHEC du rapport :"; tail -5 /tmp/rapport.log; }
exit $STATUT
