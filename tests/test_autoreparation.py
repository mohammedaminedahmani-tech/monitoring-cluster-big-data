"""Tests des décisions de l'auto-réparation (sans Docker ni Kafka)."""
from autoreparation.decision import Action, ConfigReparation, action_pour, decider

CFG = ConfigReparation()


def test_conteneur_arrete_redemarre():
    attendu = Action("start", "datanode2", "le conteneur datanode2 est arrêté")
    assert action_pour("datanode2", "conteneur_absent", CFG) == attendu


def test_service_injoignable_redemarre_son_conteneur():
    assert action_pour("hdfs", "service_injoignable", CFG).conteneur == "namenode"
    assert action_pour("yarn", "service_injoignable", CFG).commande == "restart"


def test_alertes_non_reparables():
    # surcharge, anomalie ML, job en échec : la cause peut être un vrai travail, on ne touche à rien
    for code in ("cpu_eleve", "anomalie_comportement", "jobs_en_echec", "yarn_memoire_saturee"):
        assert action_pour("datanode1", code, CFG) is None


def test_seuls_les_conteneurs_du_cluster_sont_reparables():
    # la plateforme de monitoring elle-même n'est jamais redémarrée par l'auto-réparation
    assert action_pour("mon-postgres", "conteneur_absent", CFG) is None


def test_garde_fou_apres_trop_de_tentatives():
    assert decider("datanode2", "conteneur_absent", 2, CFG)[0] == "agir"
    assert decider("datanode2", "conteneur_absent", 3, CFG)[0] == "abandonner"


def test_interrupteur():
    assert decider("datanode2", "conteneur_absent", 0, ConfigReparation(active=False)) == ("ignorer", None)
