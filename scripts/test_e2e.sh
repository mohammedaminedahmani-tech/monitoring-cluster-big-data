#!/usr/bin/env bash
# Test de bout en bout de la plateforme de monitoring.
#
# 1. démarre la plateforme ET le cluster Hadoop/Spark (profil "cluster") ;
# 2. attend que la chaîne collecteur -> Kafka -> Spark -> PostgreSQL fonctionne,
#    puis exécute un calcul Spark sur YARN (SparkPi) et vérifie que le jeu de données réel Olist est
#    chargé dans HDFS et analysé par les jobs réguliers ;
# 3. provoque une panne : arrêt du conteneur datanode2 ;
# 4. vérifie qu'une alerte CRITIQUE "conteneur_absent" s'ouvre ;
# 5. vérifie que l'auto-réparation redémarre datanode2 seule et que l'alerte passe à RESOLUE.
#
# Utilisé par la CI (.github/workflows/e2e.yml) ; lançable aussi à la main (Linux / Git Bash).
set -euo pipefail

cd "$(dirname "$0")/.."
[ -f .env ] || cp .env.example .env
set -a; . ./.env; set +a

sql() {   # exécute une requête dans PostgreSQL et renvoie le résultat brut
  docker exec mon-postgres psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -tAc "$1" 2>/dev/null | tr -d '[:space:]'
}

attendre() {   # attendre <description> <délai max en s> <requête SQL> <valeur attendue>
  local description=$1 delai=$2 requete=$3 attendu=$4 debut=$SECONDS valeur=""
  echo "... $description (max ${delai}s)"
  while (( SECONDS - debut < delai )); do
    valeur=$(sql "$requete" || true)
    if [ "$valeur" = "$attendu" ]; then
      echo "OK  $description ($((SECONDS - debut))s)"
      return 0
    fi
    sleep 5
  done
  echo "ECHEC  $description : obtenu '$valeur', attendu '$attendu'"
  return 1
}

echo "===== 1. Démarrage de la plateforme et du cluster ====="
docker compose --profile cluster up -d --build

echo "===== 2. La chaîne de monitoring fonctionne ====="
attendre "mesures de datanode2 enregistrées" 600 \
  "SELECT count(*) > 0 FROM mesures_systeme WHERE conteneur = 'datanode2'" "t"
attendre "HDFS voit 2 DataNodes vivants" 300 \
  "SELECT valeur FROM metriques_services WHERE service = 'hdfs' AND metrique = 'datanodes_vivants'
   ORDER BY horodatage DESC LIMIT 1" "2"

attendre "YARN voit 2 NodeManagers actifs" 300 \
  "SELECT valeur FROM metriques_services WHERE service = 'yarn' AND metrique = 'noeuds_actifs'
   ORDER BY horodatage DESC LIMIT 1" "2"

echo "===== Calcul Spark exécuté sur YARN (SparkPi) ====="
if docker exec spark-client sh -c '/opt/spark/bin/spark-submit --class org.apache.spark.examples.SparkPi \
     /opt/spark/examples/jars/spark-examples_*.jar 20' > /tmp/sparkpi.log 2>&1 \
   && grep -q "Pi is roughly" /tmp/sparkpi.log; then
  echo "OK  $(grep "Pi is roughly" /tmp/sparkpi.log)"
else
  echo "ECHEC  le calcul Spark sur YARN n'a pas abouti :"; tail -40 /tmp/sparkpi.log; exit 1
fi

attendre "les jobs Spark réguliers (ingestion + rapport) réussissent" 600 \
  "SELECT coalesce(max(valeur), 0) >= 1 FROM metriques_services
   WHERE service = 'jobs' AND metrique = 'jobs_reussis'" "t"

echo "===== Données réelles Olist : chargées dans HDFS puis analysées par les jobs ====="
debut=$SECONDS
until docker exec namenode hdfs dfs -test -e /data/rapports/ventes_par_etat_et_categorie/_SUCCESS 2>/dev/null; do
  if (( SECONDS - debut > 600 )); then
    echo "ECHEC  aucun rapport Olist dans HDFS après 600 s :"; docker logs --tail 30 spark-client; exit 1
  fi
  sleep 10
done
echo "OK  rapport des ventes Olist écrit dans HDFS ($((SECONDS - debut))s)"
docker exec namenode hdfs dfs -du -s -h /olist/brut /olist/commandes /data/ventes

echo "===== 3. Panne : arrêt de datanode2 ====="
docker stop datanode2
attendre "alerte CRITIQUE conteneur_absent OUVERTE" 120 \
  "SELECT count(*) FROM alertes WHERE source = 'datanode2' AND code = 'conteneur_absent'
   AND niveau = 'CRITIQUE' AND statut = 'OUVERTE'" "1"

echo "===== 4. Auto-réparation : aucune intervention humaine ====="
attendre "datanode2 redémarré automatiquement par l'auto-réparation" 180 \
  "SELECT count(*) > 0 FROM actions_reparation WHERE conteneur = 'datanode2'
   AND action = 'start' AND resultat = 'SUCCES'" "t"
attendre "alerte passée à RESOLUE" 180 \
  "SELECT count(*) FROM alertes WHERE source = 'datanode2' AND code = 'conteneur_absent'
   AND statut = 'OUVERTE'" "0"

echo "===== Actions de l'auto-réparation ====="
docker exec mon-postgres psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c \
  "SELECT horodatage, conteneur, action, resultat, message FROM actions_reparation ORDER BY horodatage"

echo "===== Chronologie des alertes ====="
docker exec mon-postgres psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c \
  "SELECT horodatage, niveau, source, code, statut, resolue_le - horodatage AS duree
   FROM alertes ORDER BY horodatage"

echo "TEST DE BOUT EN BOUT REUSSI"
