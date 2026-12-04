"""Tests du cycle de vie des alertes (ouverture unique, résolution), avec une base simulée."""
import pytest

import alertes
from regles import ConfigRegles, evaluer_presence

CFG = ConfigRegles(conteneurs_attendus=["namenode", "datanode1"])


class FausseBase:
    """Remplace PostgreSQL : enregistre le type des requêtes exécutées (INSERT, UPDATE...)."""

    def __init__(self):
        self.requetes = []

    def connect(self, **_):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return False

    def cursor(self):
        return self

    def execute(self, sql, params=None):
        self.requetes.append(sql.split()[0])

    def fetchone(self):
        return [len(self.requetes)]

    def fetchall(self):
        return []


@pytest.fixture
def gestionnaire(monkeypatch):
    base = FausseBase()
    monkeypatch.setattr(alertes.psycopg2, "connect", base.connect)

    def pas_de_kafka(**_):
        raise RuntimeError("pas de Kafka pendant les tests")

    monkeypatch.setattr(alertes, "KafkaProducer", pas_de_kafka)
    g = alertes.GestionnaireAlertes()
    g.base = base
    return g


def test_alerte_ouverte_une_seule_fois(gestionnaire):
    conditions, evaluees = evaluer_presence({"namenode"}, CFG)          # datanode1 absent
    assert gestionnaire.synchroniser(conditions, evaluees) == (1, 0)
    assert gestionnaire.synchroniser(conditions, evaluees) == (0, 0)    # pas de doublon
    assert gestionnaire.base.requetes.count("INSERT") == 1


def test_alerte_resolue_au_retour_a_la_normale(gestionnaire):
    gestionnaire.synchroniser(*evaluer_presence({"namenode"}, CFG))
    assert gestionnaire.synchroniser(*evaluer_presence({"namenode", "datanode1"}, CFG)) == (0, 1)
    assert gestionnaire.actives == {}
    assert "UPDATE" in gestionnaire.base.requetes
