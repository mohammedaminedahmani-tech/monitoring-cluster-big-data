"""Tests des décisions de l'auto-réparation (sans Docker ni Kafka)."""
from autoreparation.decision import Action, ConfigReparation, action_pour, decider, reporter_nettoyage

CFG = ConfigReparation()


def test_conteneur_arrete_redemarre():
    attendu = Action("start", "datanode2", "le conteneur datanode2 est arrêté")
    assert action_pour("datanode2", "conteneur_absent", CFG) == attendu


def test_service_injoignable_redemarre_son_conteneur():
    assert action_pour("hdfs", "service_injoignable", CFG).conteneur == "namenode"
    assert action_pour("yarn", "service_injoignable", CFG).commande == "restart"


def test_trois_nouvelles_reparations():
    assert action_pour("jobs", "jobs_en_echec", CFG).commande == "relancer_jobs"
    assert action_pour("spark", "application_bloquee", CFG).commande == "debloquer_yarn"
    preventive = action_pour("donnees", "hdfs_saturation_prevue", CFG)
    assert (preventive.commande, preventive.conteneur) == ("nettoyer_hdfs", "namenode")


def test_alertes_non_reparables():
    # surcharge, anomalie ML, fuite mémoire prévue : la cause peut être un vrai travail, on ne touche à rien
    for code in ("cpu_eleve", "anomalie_comportement", "memoire_saturation_prevue", "yarn_memoire_saturee"):
        assert action_pour("datanode1", code, CFG) is None


def test_seuls_les_conteneurs_du_cluster_sont_reparables():
    # la plateforme de monitoring elle-même n'est jamais redémarrée par l'auto-réparation
    assert action_pour("mon-postgres", "conteneur_absent", CFG) is None


def test_garde_fou_apres_trop_de_tentatives():
    assert decider("datanode2", "conteneur_absent", 2, CFG)[0] == "agir"
    assert decider("datanode2", "conteneur_absent", 3, CFG)[0] == "abandonner"


def test_interrupteur():
    assert decider("datanode2", "conteneur_absent", 0, ConfigReparation(active=False)) == ("ignorer", None)


def test_nettoyage_attend_la_fin_des_jobs():
    assert reporter_nettoyage(jobs_en_cours=1, reports_deja_faits=0) is True     # un job lit HDFS : on attend
    assert reporter_nettoyage(jobs_en_cours=0, reports_deja_faits=3) is False    # plus de job : on nettoie


def test_nettoyage_force_si_les_jobs_ne_finissent_pas():
    assert reporter_nettoyage(jobs_en_cours=2, reports_deja_faits=10, max_reports=10) is False   # la saturation prime
