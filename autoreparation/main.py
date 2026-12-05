"""Service d'auto-réparation.

1. Écoute le topic Kafka "alerts" (alertes publiées par le job Spark Structured Streaming).
2. Pour une alerte réparable, attend AUTOREPARATION_DELAI secondes : le problème peut disparaître seul.
3. Si l'alerte est toujours OUVERTE dans PostgreSQL, exécute l'action (voir decision.py),
   l'enregistre dans la table actions_reparation, puis revérifie plus tard.
4. Au-delà de AUTOREPARATION_MAX_TENTATIVES tentatives par heure sur un conteneur : abandon,
   enregistré lui aussi (un humain doit intervenir).
"""
import json
import logging
import os
import subprocess
import time
import urllib.request

import psycopg2
from kafka import KafkaConsumer
from kafka.serializer import Deserializer

from autoreparation.decision import ConfigReparation, action_pour, decider, reporter_nettoyage

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)-7s | %(message)s")
logging.getLogger("kafka").setLevel(logging.WARNING)
log = logging.getLogger("autoreparation")

DSN = dict(
    host=os.getenv("POSTGRES_HOST", "mon-postgres"),
    dbname=os.getenv("POSTGRES_DB", "monitoring"),
    user=os.getenv("POSTGRES_USER", "monitoring"),
    password=os.getenv("POSTGRES_PASSWORD", ""),
)
TABLE = """
CREATE TABLE IF NOT EXISTS actions_reparation (
    id          BIGSERIAL PRIMARY KEY,
    horodatage  TIMESTAMPTZ NOT NULL DEFAULT now(),
    source      TEXT NOT NULL,       -- source de l'alerte (conteneur ou service)
    code        TEXT NOT NULL,       -- code de l'alerte (ex. conteneur_absent)
    conteneur   TEXT NOT NULL,       -- conteneur sur lequel on agit
    action      TEXT NOT NULL,       -- start, restart ou abandon
    resultat    TEXT NOT NULL,       -- SUCCES, ECHEC ou ABANDON
    message     TEXT
);
CREATE INDEX IF NOT EXISTS idx_actions_reparation ON actions_reparation (conteneur, horodatage DESC);
"""


class DeserialiseurJSON(Deserializer):
    """Messages JSON du topic "alerts" -> dictionnaires Python."""

    def deserialize(self, topic, bytes_):
        return json.loads(bytes_.decode("utf-8"))


def sql(requete, params=(), lecture=False):
    with psycopg2.connect(**DSN) as cnx, cnx.cursor() as cur:
        cur.execute(requete, params)
        return cur.fetchone() if lecture else None


def alerte_ouverte(source, code):
    return sql("SELECT count(*) FROM alertes WHERE source = %s AND code = %s AND statut = 'OUVERTE'",
               (source, code), lecture=True)[0] > 0


def tentatives_recentes(conteneur):
    return sql("""SELECT count(*) FROM actions_reparation
                  WHERE conteneur = %s AND action <> 'abandon' AND horodatage > now() - interval '1 hour'""",
               (conteneur,), lecture=True)[0]


def deja_abandonne(conteneur):
    return sql("""SELECT count(*) FROM actions_reparation
                  WHERE conteneur = %s AND action = 'abandon' AND horodatage > now() - interval '1 hour'""",
               (conteneur,), lecture=True)[0] > 0


YARN_URL = os.getenv("YARN_URL", "http://resourcemanager:8088")
LOTS_A_GARDER = int(os.getenv("NETTOYAGE_LOTS_A_GARDER", "6"))
NETTOYAGE_HDFS = (
    "hdfs dfs -ls /data/ventes 2>/dev/null | grep 'lot=' | sort -k6,7 | head -n -{n} "
    "| awk '{{print $8}}' | xargs -r hdfs dfs -rm -r -skipTrash"
)


ATTENTE_JOBS_S = float(os.getenv("NETTOYAGE_ATTENTE_JOBS", "30"))   # délai entre deux vérifications
MAX_REPORTS = int(os.getenv("NETTOYAGE_MAX_REPORTS", "10"))          # 10 x 30 s = 5 min au plus
reports = {}                                                         # {(source, code): reports déjà faits}


def jobs_spark_en_cours():
    """Nombre d'applications Spark en cours sur YARN (0 si YARN ne répond pas : on ne bloque pas)."""
    try:
        with urllib.request.urlopen(f"{YARN_URL}/ws/v1/cluster/apps?states=RUNNING&applicationTypes=SPARK",
                                    timeout=10) as r:
            return len(((json.load(r).get("apps") or {}).get("app")) or [])
    except Exception as erreur:
        log.warning("YARN injoignable pour vérifier les jobs en cours : %s", erreur)
        return 0


def docker(*args):
    r = subprocess.run(["docker", *args], capture_output=True, text=True, timeout=180)
    return r.returncode == 0, (r.stdout + r.stderr).strip()


def debloquer_yarn(attente_min_s):
    """Arrête (état KILLED) les applications Spark en attente de ressources depuis trop longtemps."""
    with urllib.request.urlopen(f"{YARN_URL}/ws/v1/cluster/apps?states=ACCEPTED&applicationTypes=SPARK",
                                timeout=10) as r:
        apps = ((json.load(r).get("apps") or {}).get("app")) or []
    maintenant = time.time() * 1000
    bloquees = [a["id"] for a in apps if maintenant - (a.get("startedTime") or maintenant) > attente_min_s * 1000]
    for app_id in bloquees:
        requete = urllib.request.Request(
            f"{YARN_URL}/ws/v1/cluster/apps/{app_id}/state?user.name=hadoop",
            data=json.dumps({"state": "KILLED"}).encode(), method="PUT",
            headers={"Content-Type": "application/json"})
        urllib.request.urlopen(requete, timeout=10).close()
    return True, f"{len(bloquees)} application(s) bloquée(s) arrêtée(s) : {', '.join(bloquees) or 'aucune'}"


def executer(action):
    """Exécute l'action ; retourne (réussite, détail)."""
    if action.commande in ("start", "restart"):
        return docker(action.commande, action.conteneur)
    if action.commande == "relancer_jobs":
        return docker("exec", "-d", action.conteneur, "bash", "/opt/jobs/cycle.sh", "relance automatique")
    if action.commande == "debloquer_yarn":
        return debloquer_yarn(float(os.getenv("SEUIL_ATTENTE_APP", "300")))
    if action.commande == "nettoyer_hdfs":
        return docker("exec", action.conteneur, "bash", "-c", NETTOYAGE_HDFS.format(n=LOTS_A_GARDER))
    return False, f"action inconnue : {action.commande}"


def enregistrer(source, code, action, commande, resultat, message):
    sql("""INSERT INTO actions_reparation (source, code, conteneur, action, resultat, message)
           VALUES (%s, %s, %s, %s, %s, %s)""", (source, code, action.conteneur, commande, resultat, message))


def traiter(source, code, cfg):
    """Traite une alerte arrivée à échéance. Retourne le délai (s) avant de revenir, ou None."""
    if not alerte_ouverte(source, code):
        reports.pop((source, code), None)
        log.info("Alerte %s / %s déjà résolue : aucune action nécessaire", source, code)
        return None
    cible = action_pour(source, code, cfg)
    if cible is None:
        return None
    decision, action = decider(source, code, tentatives_recentes(cible.conteneur), cfg)
    if decision == "ignorer":
        return None
    if decision == "agir" and action.commande == "nettoyer_hdfs":
        en_cours, deja = jobs_spark_en_cours(), reports.get((source, code), 0)
        if reporter_nettoyage(en_cours, deja, MAX_REPORTS):
            reports[(source, code)] = deja + 1
            log.info("Nettoyage HDFS reporté de %ss : %s job(s) Spark en cours (report %s/%s)",
                     ATTENTE_JOBS_S, en_cours, deja + 1, MAX_REPORTS)
            return ATTENTE_JOBS_S
        if en_cours:
            log.warning("Nettoyage HDFS forcé : jobs toujours en cours après %s reports, la saturation prime",
                        MAX_REPORTS)
        reports.pop((source, code), None)
    if decision == "abandonner":
        if not deja_abandonne(action.conteneur):
            message = (f"{cfg.max_tentatives} tentatives sans succès sur {action.conteneur} : "
                       "intervention humaine requise")
            enregistrer(source, code, action, "abandon", "ABANDON", message)
            log.error("ABANDON : %s", message)
        return None
    reussi, detail = executer(action)
    if reussi:
        message = f"Auto-réparation : {action.commande} sur {action.conteneur} ({action.raison})"
        if action.commande == "debloquer_yarn":
            message += f" : {detail}"
        enregistrer(source, code, action, action.commande, "SUCCES", message)
        log.warning(message)
    else:
        message = f"Échec de {action.commande} sur {action.conteneur} : {detail[:200]}"
        enregistrer(source, code, action, action.commande, "ECHEC", message)
        log.error(message)
    return cfg.verification_s


def main():
    cfg = ConfigReparation.depuis_env()
    for _ in range(30):                         # PostgreSQL peut démarrer après nous
        try:
            sql(TABLE)
            break
        except psycopg2.OperationalError:
            time.sleep(5)
    log.info("Auto-réparation %s (délai %ss, %s tentatives max/heure, conteneurs : %s)",
             "ACTIVE" if cfg.active else "DÉSACTIVÉE", cfg.delai_s, cfg.max_tentatives,
             ", ".join(cfg.conteneurs_reparables))
    consommateur = KafkaConsumer(
        os.getenv("TOPIC_ALERTS", "alerts"),
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP", "mon-kafka:29092"),
        group_id="autoreparation",
        auto_offset_reset="latest",              # au démarrage, on ignore les anciennes alertes
        value_deserializer=DeserialiseurJSON(),
    )
    en_attente = {}                              # {(source, code): échéance}
    while True:
        for lot in consommateur.poll(timeout_ms=5000).values():
            for message in lot:
                e = message.value
                cle = (e.get("source"), e.get("code"))
                if e.get("evenement") == "OUVERTE" and decider(*cle, 0, cfg)[0] != "ignorer":
                    log.info("Alerte réparable reçue : %s / %s -> action dans %ss si elle persiste", *cle, cfg.delai_s)
                    en_attente[cle] = time.time() + cfg.delai_s
                elif e.get("evenement") == "RESOLUE" and en_attente.pop(cle, None) is not None:
                    reports.pop(cle, None)
                    log.info("Alerte %s / %s résolue avant l'action : réparation annulée", *cle)
        maintenant = time.time()
        for cle in [k for k, echeance in en_attente.items() if echeance <= maintenant]:
            del en_attente[cle]
            try:
                delai = traiter(*cle, cfg)
                if delai:
                    en_attente[cle] = maintenant + delai   # on revérifiera (ou on attend la fin des jobs)
            except Exception as erreur:
                log.error("Erreur pendant la réparation de %s / %s : %s", *cle, erreur)


if __name__ == "__main__":
    main()
