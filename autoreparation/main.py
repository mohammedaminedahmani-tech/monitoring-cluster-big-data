"""Service d'auto-réparation.

1. Écoute le topic Kafka "alerts" (alertes publiées par le job Spark Structured Streaming).
2. Pour une alerte réparable, attend AUTOREPARATION_DELAI secondes : le problème peut disparaître seul.
3. Si l'alerte est toujours OUVERTE dans PostgreSQL, exécute l'action (docker start / restart),
   l'enregistre dans la table actions_reparation, puis revérifie plus tard.
4. Au-delà de AUTOREPARATION_MAX_TENTATIVES tentatives par heure sur un conteneur : abandon,
   enregistré lui aussi (un humain doit intervenir).
"""
import json
import logging
import os
import subprocess
import time

import psycopg2
from kafka import KafkaConsumer
from kafka.serializer import Deserializer

from autoreparation.decision import ConfigReparation, action_pour, decider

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
                  WHERE conteneur = %s AND action IN ('start', 'restart') AND horodatage > now() - interval '1 hour'""",
               (conteneur,), lecture=True)[0]


def deja_abandonne(conteneur):
    return sql("""SELECT count(*) FROM actions_reparation
                  WHERE conteneur = %s AND action = 'abandon' AND horodatage > now() - interval '1 hour'""",
               (conteneur,), lecture=True)[0] > 0


def enregistrer(source, code, action, commande, resultat, message):
    sql("""INSERT INTO actions_reparation (source, code, conteneur, action, resultat, message)
           VALUES (%s, %s, %s, %s, %s, %s)""", (source, code, action.conteneur, commande, resultat, message))


def traiter(source, code, cfg):
    """Traite une alerte arrivée à échéance. Retourne True s'il faudra revérifier plus tard."""
    if not alerte_ouverte(source, code):
        log.info("Alerte %s / %s déjà résolue : aucune action nécessaire", source, code)
        return False
    cible = action_pour(source, code, cfg)
    if cible is None:
        return False
    decision, action = decider(source, code, tentatives_recentes(cible.conteneur), cfg)
    if decision == "ignorer":
        return False
    if decision == "abandonner":
        if not deja_abandonne(action.conteneur):
            message = (f"{cfg.max_tentatives} tentatives sans succès sur {action.conteneur} : "
                       "intervention humaine requise")
            enregistrer(source, code, action, "abandon", "ABANDON", message)
            log.error("ABANDON : %s", message)
        return False
    resultat = subprocess.run(["docker", action.commande, action.conteneur],
                              capture_output=True, text=True, timeout=120)
    if resultat.returncode == 0:
        message = f"Auto-réparation : docker {action.commande} {action.conteneur} ({action.raison})"
        enregistrer(source, code, action, action.commande, "SUCCES", message)
        log.warning(message)
    else:
        message = f"Échec de docker {action.commande} {action.conteneur} : {resultat.stderr.strip()[:200]}"
        enregistrer(source, code, action, action.commande, "ECHEC", message)
        log.error(message)
    return True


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
                elif e.get("evenement") == "RESOLUE":
                    en_attente.pop(cle, None)
        maintenant = time.time()
        for cle in [k for k, echeance in en_attente.items() if echeance <= maintenant]:
            del en_attente[cle]
            try:
                if traiter(*cle, cfg):
                    en_attente[cle] = maintenant + cfg.verification_s   # on revérifiera
            except Exception as erreur:
                log.error("Erreur pendant la réparation de %s / %s : %s", *cle, erreur)


if __name__ == "__main__":
    main()
