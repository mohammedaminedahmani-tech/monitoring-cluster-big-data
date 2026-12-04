"""Point d'entrée du collecteur : collecte périodique des métriques et envoi vers Kafka.

Lancement (depuis la racine du projet) :  python -m collector.main
"""
import json
import logging
import time
from datetime import datetime, timezone

from kafka import KafkaProducer
from kafka.serializer import Serializer

from collector import config
from collector.sources import collecter_services, collecter_systeme

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)-7s | %(message)s")
log = logging.getLogger("collecteur")
logging.getLogger("kafka").setLevel(logging.WARNING)   # masque les messages techniques de la bibliothèque Kafka


class SerialiseurTexte(Serializer):
    """Clé du message : texte -> octets UTF-8."""
    def serialize(self, topic, valeur):
        return valeur.encode("utf-8")


class SerialiseurJSON(Serializer):
    """Valeur du message : dictionnaire Python -> JSON -> octets UTF-8."""
    def serialize(self, topic, valeur):
        return json.dumps(valeur, ensure_ascii=False).encode("utf-8")


def creer_producteur():
    return KafkaProducer(
        bootstrap_servers=config.KAFKA_BOOTSTRAP,
        key_serializer=SerialiseurTexte(),
        value_serializer=SerialiseurJSON(),
        acks="all",    # le message est confirmé seulement quand Kafka l'a bien écrit
        retries=5,     # nouvel essai automatique en cas d'erreur réseau passagère
    )


def un_cycle(producteur):
    """Collecte toutes les métriques une fois et les envoie dans Kafka."""
    horodatage = datetime.now(timezone.utc).isoformat(timespec="seconds")

    systeme = collecter_systeme()
    for m in systeme:
        message = {"type": "systeme", "horodatage": horodatage, **m}
        producteur.send(config.TOPIC_METRICS, key=m["conteneur"], value=message)

    services = collecter_services()
    for s in services:
        message = {"type": "service", "horodatage": horodatage, **s}
        producteur.send(config.TOPIC_METRICS, key=s["service"], value=message)

    producteur.flush()
    etat = " | ".join(f"{s['service']}={'OK' if s['metriques']['disponible'] else 'KO'}" for s in services)
    log.info("%d conteneurs + %d services envoyés (%s)", len(systeme), len(services), etat)


def main():
    log.info("Démarrage : Kafka=%s, topic=%s, intervalle=%ss",
             config.KAFKA_BOOTSTRAP, config.TOPIC_METRICS, config.INTERVALLE_SECONDES)
    producteur = creer_producteur()
    try:
        while True:
            debut = time.time()
            try:
                un_cycle(producteur)
            except Exception:
                log.exception("Erreur pendant le cycle de collecte (on continue)")
            # on garde un rythme régulier, quelle que soit la durée de la collecte
            time.sleep(max(0.0, config.INTERVALLE_SECONDES - (time.time() - debut)))
    except KeyboardInterrupt:
        log.info("Arrêt demandé (Ctrl+C)")
    finally:
        producteur.close()


if __name__ == "__main__":
    main()
