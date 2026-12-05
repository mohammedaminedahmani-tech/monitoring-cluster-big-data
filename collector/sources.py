"""Récupération des données brutes : `docker stats` et API REST des services."""
import json
import logging
import subprocess

import requests

from collector import config
from collector.parsers import (parser_docker_stats, parser_donnees_hdfs, parser_hdfs, parser_jobs,
                               parser_spark, parser_yarn)

log = logging.getLogger(__name__)


def collecter_systeme():
    """Retourne la liste des métriques système (une entrée par conteneur en marche)."""
    resultat = subprocess.run(
        ["docker", "stats", "--no-stream", "--format", "{{json .}}"],
        capture_output=True, text=True, timeout=30,
    )
    if resultat.returncode != 0:
        log.error("docker stats a échoué : %s", resultat.stderr.strip())
        return []
    mesures = [parser_docker_stats(json.loads(ligne)) for ligne in resultat.stdout.splitlines() if ligne.strip()]
    return [m for m in mesures if _a_surveiller(m["conteneur"])]


def _a_surveiller(nom):
    """Écarte les conteneurs ignorés et ceux sans nom ("--" : conteneur en cours de création/suppression)."""
    if nom.strip() in ("", "--"):
        return False
    return not any(motif in nom for motif in config.CONTENEURS_IGNORES)


def _appeler(url):
    reponse = requests.get(url, timeout=config.TIMEOUT_HTTP)
    if reponse.status_code == 404 and "webhdfs" in url:
        return {}                      # dossier HDFS pas encore créé : ce n'est pas une panne
    reponse.raise_for_status()
    return reponse.json()


def collecter_service(nom, url, parser):
    """Interroge l'API d'un service.

    Si le service ne répond pas, on renvoie disponible = 0 : c'est justement une
    information essentielle pour le monitoring (service tombé).
    """
    try:
        metriques = parser(_appeler(url))
        metriques["disponible"] = 1
    except Exception as erreur:  # service arrêté, timeout, réponse inattendue...
        log.warning("Service %s indisponible : %s", nom, erreur)
        metriques = {"disponible": 0}
    return {"service": nom, "metriques": metriques}


def collecter_services():
    return [
        collecter_service("hdfs", config.HDFS_JMX_URL, parser_hdfs),
        collecter_service("yarn", config.YARN_METRICS_URL, parser_yarn),
        collecter_service("spark", config.SPARK_APPS_URL, parser_spark),
        collecter_service("jobs", config.JOBS_SPARK_URL,
                          lambda r: parser_jobs(r, config.FENETRE_JOBS_MINUTES)),
        collecter_service("donnees", config.DONNEES_HDFS_URL,
                          lambda r: parser_donnees_hdfs(r, config.BUDGET_DONNEES_MO, config.REPLICATION_HDFS)),
    ]
