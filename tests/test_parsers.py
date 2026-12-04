"""Tests du collecteur : conversion des réponses brutes en métriques."""
import pytest

from collector.parsers import (couple_en_mo, groupe_du_conteneur, parser_docker_stats, parser_hdfs,
                               parser_spark, parser_yarn, pourcentage, taille_en_mo)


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
    ("spark-master", "spark"), ("tp-spark-spark-worker-1", "spark"),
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
    m = parser_spark({"status": "ALIVE", "aliveworkers": 1, "cores": 2, "coresused": 1,
                      "memory": 1024, "memoryused": 512, "activeapps": [{}]})
    assert m["master_vivant"] == 1
    assert m["coeurs_utilises_pct"] == 50.0
    assert m["apps_actives"] == 1
    assert parser_spark({"status": "STANDBY"})["master_vivant"] == 0
