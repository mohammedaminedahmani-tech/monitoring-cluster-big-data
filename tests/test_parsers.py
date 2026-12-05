"""Tests du collecteur : conversion des réponses brutes en métriques."""
import pytest

from collector.parsers import (couple_en_mo, groupe_du_conteneur, parser_docker_stats, parser_hdfs,
                               parser_donnees_hdfs, parser_jobs, parser_spark, parser_yarn, pourcentage, taille_en_mo)


@pytest.mark.parametrize("texte, attendu", [("12.5%", 12.5), ("0%", 0.0), ("--", 0.0), ("", 0.0)])
def test_pourcentage(texte, attendu):
    assert pourcentage(texte) == attendu


@pytest.mark.parametrize("texte, attendu", [
    ("215MiB", 215.0), ("1.2GiB", 1228.8), ("512KiB", 0.5), ("0B", 0.0), ("illisible", 0.0),
])
def test_taille_en_mo(texte, attendu):
    assert taille_en_mo(texte) == pytest.approx(attendu, abs=0.01)


def test_couple_en_mo():
    utilise, limite = couple_en_mo("278.5MiB / 7.622GiB")
    assert utilise == pytest.approx(278.5)
    assert limite == pytest.approx(7804.9, abs=0.1)


@pytest.mark.parametrize("nom, groupe", [
    ("namenode", "hadoop"), ("datanode1", "hadoop"), ("resourcemanager", "hadoop"),
    ("nodemanager2", "hadoop"), ("spark-client", "spark"),
    ("mon-kafka", "monitoring"), ("mongodb", "autre"),
])
def test_groupe_du_conteneur(nom, groupe):
    assert groupe_du_conteneur(nom) == groupe


def test_parser_docker_stats():
    m = parser_docker_stats({"Name": "namenode", "CPUPerc": "1.58%", "MemPerc": "3.57%",
                             "MemUsage": "278.5MiB / 7.622GiB", "NetIO": "1.2kB / 3.4MB",
                             "BlockIO": "0B / 12.3MB", "PIDs": "61"})
    assert m["conteneur"] == "namenode"
    assert m["groupe"] == "hadoop"
    assert m["cpu_pct"] == 1.58
    assert m["mem_mo"] == pytest.approx(278.5)
    assert m["processus"] == 61


def test_parser_hdfs():
    m = parser_hdfs({"beans": [{"NumLiveDataNodes": 2, "NumDeadDataNodes": 0, "CapacityTotal": 1000,
                                "CapacityRemaining": 900, "FilesTotal": 19, "BlocksTotal": 5,
                                "UnderReplicatedBlocks": 0}]})
    assert m["datanodes_vivants"] == 2
    assert m["capacite_utilisee_pct"] == 10.0


def test_parser_yarn_sans_division_par_zero():
    m = parser_yarn({"clusterMetrics": {"activeNodes": 1, "allocatedMB": 0, "totalMB": 0}})
    assert m["noeuds_actifs"] == 1
    assert m["memoire_allouee_pct"] == 0.0


def test_parser_spark():
    reponse = {"apps": {"app": [
        {"state": "RUNNING", "runningContainers": 3, "allocatedMB": 3072, "allocatedVCores": 3},
        {"state": "ACCEPTED", "runningContainers": 0, "allocatedMB": 0, "allocatedVCores": 0},
    ]}}
    m = parser_spark(reponse)
    assert m["apps_en_cours"] == 1
    assert m["apps_en_attente"] == 1
    assert m["conteneurs"] == 3
    assert m["memoire_allouee_mo"] == 3072


def test_parser_spark_aucune_application():
    # YARN renvoie "apps": null quand aucune application ne tourne
    assert parser_spark({"apps": None})["apps_en_cours"] == 0


def test_parser_jobs_fenetre_glissante():
    maintenant = 1_000_000_000
    reponse = {"apps": {"app": [
        {"finishedTime": maintenant - 60_000, "finalStatus": "SUCCEEDED", "elapsedTime": 40_000},
        {"finishedTime": maintenant - 120_000, "finalStatus": "SUCCEEDED", "elapsedTime": 80_000},
        {"finishedTime": maintenant - 180_000, "finalStatus": "FAILED", "elapsedTime": 5_000},
        {"finishedTime": maintenant - 3_600_000, "finalStatus": "FAILED", "elapsedTime": 5_000},  # trop ancien
    ]}}
    m = parser_jobs(reponse, fenetre_minutes=15, maintenant_ms=maintenant)
    assert m == {"dernier_job_echoue": 0, "jobs_reussis": 2, "jobs_en_echec": 1,
                 "duree_moyenne_s": 60.0, "duree_max_s": 80.0}


def test_parser_jobs_aucun_job():
    m = parser_jobs({"apps": None}, maintenant_ms=0)
    assert m["jobs_reussis"] == 0 and m["duree_max_s"] == 0.0


def test_dernier_job_echoue():
    reponse = {"apps": {"app": [
        {"finishedTime": 900, "finalStatus": "SUCCEEDED", "elapsedTime": 1000},
        {"finishedTime": 950, "finalStatus": "KILLED", "elapsedTime": 1000},
    ]}}
    assert parser_jobs(reponse, maintenant_ms=1000)["dernier_job_echoue"] == 1


def test_application_bloquee_en_attente():
    reponse = {"apps": {"app": [{"state": "ACCEPTED", "startedTime": 100_000}]}}
    assert parser_spark(reponse, maintenant_ms=500_000)["attente_max_s"] == 400.0


def test_parser_donnees_hdfs():
    m = parser_donnees_hdfs({"ContentSummary": {"length": 256 * 1024 * 1024, "fileCount": 7}}, budget_mo=1024)
    assert m["volume_mo"] == 512.0 and m["occupation_pct"] == 50.0 and m["fichiers"] == 7
    assert parser_donnees_hdfs({})["volume_mo"] == 0.0          # dossier /data pas encore créé


def test_donnees_hdfs_ignore_blocs_reserves():
    # Fichier en cours d'écriture : spaceConsumed compte un bloc réservé de 128 Mo x 2, length les vrais octets
    reponse = {"ContentSummary": {"length": 10 * 1024 * 1024, "spaceConsumed": 276 * 1024 * 1024}}
    assert parser_donnees_hdfs(reponse, budget_mo=600, replication=2)["volume_mo"] == 20.0
