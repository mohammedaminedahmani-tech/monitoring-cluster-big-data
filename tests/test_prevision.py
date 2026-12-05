"""Tests de la prévision de saturation (régression linéaire sur la tendance)."""
from prevision import Previsions, Tendance
from regles import ConfigRegles, evaluer_previsions

CFG = ConfigRegles(conteneurs_attendus=[])


def test_croissance_reguliere_prevue():
    t = Tendance()
    for minute in range(0, 31):                     # +1 % par minute pendant 30 min : de 40 % à 70 %
        t.ajouter(minute * 60, 40 + minute)
    assert abs(t.secondes_avant(90) - 20 * 60) < 1  # il reste 20 points -> 20 minutes


def test_pas_de_prevision_sans_recul():
    t = Tendance()
    for seconde in range(0, 300, 10):               # seulement 5 minutes de données
        t.ajouter(seconde, seconde)
    assert t.secondes_avant(90) is None


def test_mesure_stable_ou_qui_oscille():
    stable, oscille = Tendance(), Tendance()
    for minute in range(0, 31):
        stable.ajouter(minute * 60, 50)
        oscille.ajouter(minute * 60, 50 + (5 if minute % 2 else -5))
    assert stable.secondes_avant(90) is None
    assert oscille.secondes_avant(90) is None       # la droite n'explique pas les points (R² faible)


def test_alerte_predictive_hdfs():
    previsions = Previsions()
    conditions = []
    for minute in range(0, 31):                     # le volume HDFS grossit de 1 % par minute
        services = {"donnees": {"disponible": 1, "occupation_pct": 40 + minute}}
        conditions, evaluees = evaluer_previsions(previsions, services, {}, minute * 60, CFG)
    assert [c.code for c in conditions] == ["hdfs_saturation_prevue"]
    assert conditions[0].type == "prevision"
    assert ("donnees", "hdfs_saturation_prevue") in evaluees
