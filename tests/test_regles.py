"""Tests des règles d'alerte (seuils fixes)."""
from regles import CRITIQUE, ConfigRegles, evaluer_fenetre, evaluer_presence, evaluer_services

CFG = ConfigRegles(conteneurs_attendus=["namenode", "datanode1", "datanode2"])


def codes(conditions):
    return {(c.source, c.code) for c in conditions}


def test_cluster_sain_aucune_alerte():
    derniers = {
        "hdfs": {"disponible": 1, "datanodes_vivants": 2, "datanodes_morts": 0,
                 "blocs_sous_repliques": 0, "capacite_utilisee_pct": 8},
        "yarn": {"disponible": 1, "noeuds_actifs": 2, "noeuds_perdus": 0,
                 "noeuds_defaillants": 0, "memoire_allouee_pct": 0},
        "spark": {"disponible": 1, "apps_en_cours": 1, "apps_en_attente": 0},
    }
    conditions, evaluees = evaluer_services(derniers, CFG)
    assert conditions == []
    assert ("hdfs", "datanodes_manquants") in evaluees


def test_service_injoignable_masque_les_autres_regles():
    conditions, evaluees = evaluer_services({"yarn": {"disponible": 0}}, CFG)
    assert codes(conditions) == {("yarn", "service_injoignable")}
    assert conditions[0].niveau == CRITIQUE
    # les règles internes de YARN ne sont pas évaluées : leurs alertes ne doivent pas être "résolues"
    assert ("yarn", "yarn_noeuds_manquants") not in evaluees


def test_nodemanager_manquant():
    yarn = {"disponible": 1, "noeuds_actifs": 1, "noeuds_perdus": 0, "noeuds_defaillants": 0}
    conditions, _ = evaluer_services({"yarn": yarn}, CFG)
    assert ("yarn", "yarn_noeuds_manquants") in codes(conditions)
    assert "1 NodeManager(s) actif(s) sur 2 attendus" in conditions[0].message


def test_datanode_manquant():
    conditions, _ = evaluer_services({"hdfs": {"disponible": 1, "datanodes_vivants": 1, "datanodes_morts": 0}}, CFG)
    assert ("hdfs", "datanodes_manquants") in codes(conditions)
    assert "1 DataNode(s) vivant(s) sur 2 attendus" in conditions[0].message


def test_conteneur_absent():
    conditions, evaluees = evaluer_presence({"namenode", "datanode1"}, CFG)
    assert codes(conditions) == {("datanode2", "conteneur_absent")}
    assert len(evaluees) == 3


def test_fenetre_surcharge_cpu_et_memoire():
    conditions, _ = evaluer_fenetre("datanode1", cpu_moy=95.0, mem_pct_moy=90.0, cfg=CFG)
    assert codes(conditions) == {("datanode1", "cpu_eleve"), ("datanode1", "memoire_elevee")}


def test_fenetre_normale():
    conditions, evaluees = evaluer_fenetre("datanode1", cpu_moy=1.0, mem_pct_moy=3.0, cfg=CFG)
    assert conditions == []
    assert evaluees == {("datanode1", "cpu_eleve"), ("datanode1", "memoire_elevee")}


def test_jobs_spark_en_echec_et_lents():
    jobs = {"disponible": 1, "jobs_reussis": 3, "dernier_job_echoue": 1, "duree_max_s": 450.0}
    conditions, evaluees = evaluer_services({"jobs": jobs}, CFG)
    assert codes(conditions) == {("jobs", "jobs_en_echec"), ("jobs", "jobs_lents")}
    sains = {"disponible": 1, "jobs_reussis": 3, "dernier_job_echoue": 0, "duree_max_s": 60.0}
    assert evaluer_services({"jobs": sains}, CFG)[0] == []


def test_application_spark_bloquee():
    conditions, _ = evaluer_services({"spark": {"disponible": 1, "attente_max_s": 420}}, CFG)
    assert codes(conditions) == {("spark", "application_bloquee")}
