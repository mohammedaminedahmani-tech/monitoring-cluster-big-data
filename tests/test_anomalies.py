"""Tests du détecteur d'anomalies (modèle de ML)."""
import pytest

from anomalies import DetecteurAnomalies

MODELE = {
    "seuil_distance": 5.0,
    "seuils_conteneurs": {"datanode1": 3.0, "mon-kafka": 6.0},
    "centres": [[0.0, 0.0, 0.0]],
    "profils": {
        "datanode1": {"cpu_moy": {"mediane": 0.3, "echelle": 2.0},
                      "cpu_max": {"mediane": 0.7, "echelle": 5.0},
                      "mem_pct_moy": {"mediane": 3.0, "echelle": 1.0}},
        "mon-kafka": {"cpu_moy": {"mediane": 17.0, "echelle": 4.0},
                      "cpu_max": {"mediane": 140.0, "echelle": 30.0},
                      "mem_pct_moy": {"mediane": 42.0, "echelle": 1.0}},
    },
}


@pytest.fixture
def detecteur():
    return DetecteurAnomalies(MODELE)


def test_comportement_habituel(detecteur):
    score, _ = detecteur.score("datanode1", 0.4, 0.8, 3.0)
    assert score < 1


def test_surcharge_cpu_detectee(detecteur):
    score, indicateur = detecteur.score("datanode1", 45.0, 90.0, 3.0)
    assert score > 1
    assert indicateur == "cpu_moy"


def test_chaque_conteneur_juge_par_rapport_a_lui_meme(detecteur):
    # 18 % de CPU : normal pour Kafka, très anormal pour un DataNode
    assert detecteur.score("mon-kafka", 18.0, 140.0, 42.0)[0] < 1
    assert detecteur.score("datanode1", 18.0, 30.0, 3.0)[0] > 1


def test_conteneur_inconnu_ou_valeur_manquante(detecteur):
    assert detecteur.score("inconnu", 1.0, 1.0, 1.0) == (None, None)
    assert detecteur.score("datanode1", None, 1.0, 1.0) == (None, None)
