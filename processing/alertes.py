"""Gestion du cycle de vie des alertes : ouverture, résolution, stockage et publication.

- Une condition nouvellement vraie       -> alerte OUVERTE (insérée en base + publiée dans Kafka)
- Une condition qui reste vraie           -> rien (pas de doublon à chaque micro-batch)
- Une alerte ouverte qui n'est plus vraie -> alerte RÉSOLUE (mise à jour en base + publiée)
"""
import json
import logging
import os
import threading
from datetime import datetime, timezone

import psycopg2
from kafka import KafkaProducer

log = logging.getLogger("alertes")


class GestionnaireAlertes:
    def __init__(self):
        self.dsn = dict(
            host=os.getenv("POSTGRES_HOST", "mon-postgres"),
            port=int(os.getenv("POSTGRES_PORT_INTERNE", "5432")),
            dbname=os.getenv("POSTGRES_DB", "monitoring"),
            user=os.getenv("POSTGRES_USER", "monitoring"),
            password=os.getenv("POSTGRES_PASSWORD", ""),
        )
        self.topic = os.getenv("TOPIC_ALERTS", "alerts")
        self.verrou = threading.Lock()          # deux requêtes streaming peuvent appeler en parallèle
        self.producteur = None
        try:
            self.producteur = KafkaProducer(
                bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP", "mon-kafka:29092"),
                value_serializer=lambda v: json.dumps(v, ensure_ascii=False, default=str).encode("utf-8"),
            )
        except Exception as erreur:
            log.warning("Publication Kafka des alertes désactivée : %s", erreur)
        self.actives = self._charger_actives()   # {(source, code): id} : reprise après redémarrage
        log.info("%d alerte(s) ouverte(s) rechargée(s) depuis la base", len(self.actives))

    def _connexion(self):
        return psycopg2.connect(**self.dsn)

    def _charger_actives(self):
        with self._connexion() as cnx, cnx.cursor() as cur:
            cur.execute("SELECT id, source, code FROM alertes WHERE statut = 'OUVERTE' AND code IS NOT NULL")
            return {(source, code): id_ for id_, source, code in cur.fetchall()}

    def _publier(self, evenement):
        if self.producteur is None:
            return
        try:
            self.producteur.send(self.topic, value=evenement)
        except Exception as erreur:
            log.warning("Échec de publication Kafka : %s", erreur)

    def synchroniser(self, conditions, evaluees, horodatage=None):
        """Compare les conditions actuelles aux alertes ouvertes et met la base à jour."""
        horodatage = horodatage or datetime.now(timezone.utc)
        courantes = {c.cle: c for c in conditions}
        with self.verrou:
            nouvelles = [c for cle, c in courantes.items() if cle not in self.actives]
            resolues = [cle for cle in self.actives if cle in evaluees and cle not in courantes]
            if not nouvelles and not resolues:
                return 0, 0
            with self._connexion() as cnx, cnx.cursor() as cur:
                for c in nouvelles:
                    cur.execute(
                        """INSERT INTO alertes (horodatage, niveau, source, type, code, message, valeur, seuil, statut)
                           VALUES (%s, %s, %s, %s, %s, %s, %s, %s, 'OUVERTE') RETURNING id""",
                        (horodatage, c.niveau, c.source, c.type, c.code, c.message, c.valeur, c.seuil))
                    self.actives[c.cle] = cur.fetchone()[0]
                    log.warning("ALERTE OUVERTE  [%s] %s", c.niveau, c.message)
                    self._publier({"evenement": "OUVERTE", "horodatage": horodatage, "niveau": c.niveau,
                                   "source": c.source, "type": c.type, "code": c.code, "message": c.message,
                                   "valeur": c.valeur, "seuil": c.seuil})
                for cle in resolues:
                    id_ = self.actives.pop(cle)
                    cur.execute("UPDATE alertes SET statut = 'RESOLUE', resolue_le = %s WHERE id = %s",
                                (horodatage, id_))
                    log.warning("ALERTE RÉSOLUE  %s / %s", cle[0], cle[1])
                    self._publier({"evenement": "RESOLUE", "horodatage": horodatage,
                                   "source": cle[0], "code": cle[1]})
            if self.producteur is not None:
                self.producteur.flush()
            return len(nouvelles), len(resolues)
