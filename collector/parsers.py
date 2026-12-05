"""Fonctions de conversion : réponses brutes (docker stats, API) -> dictionnaires de métriques.

Ces fonctions sont "pures" (pas de réseau, pas de Docker) : elles sont donc faciles à tester.
"""
import time

# Facteurs de conversion vers des mégaoctets (Mo)
_UNITES = {
    "B": 1 / 1024 / 1024,
    "kB": 1000 / 1024 / 1024, "KB": 1000 / 1024 / 1024, "KiB": 1 / 1024,
    "MB": 1000 * 1000 / 1024 / 1024, "MiB": 1,
    "GB": 1000 ** 3 / 1024 / 1024, "GiB": 1024,
    "TB": 1000 ** 4 / 1024 / 1024, "TiB": 1024 * 1024,
}


def pourcentage(texte):
    """'12.5%' -> 12.5 ; '--' ou '' -> 0.0"""
    texte = texte.strip().rstrip("%")
    try:
        return float(texte)
    except ValueError:
        return 0.0


def taille_en_mo(texte):
    """'215MiB' -> 215.0 ; '1.5kB' -> 0.0014 ; '1.2GiB' -> 1228.8"""
    texte = texte.strip()
    # on teste les unités les plus longues d'abord ('MiB' avant 'B')
    for unite in sorted(_UNITES, key=len, reverse=True):
        if texte.endswith(unite):
            try:
                return round(float(texte[: -len(unite)]) * _UNITES[unite], 4)
            except ValueError:
                return 0.0
    return 0.0


def couple_en_mo(texte):
    """'215MiB / 7.622GiB' -> (215.0, 7804.93)"""
    gauche, _, droite = texte.partition("/")
    return taille_en_mo(gauche), taille_en_mo(droite)


def groupe_du_conteneur(nom):
    """Classe un conteneur par famille, pour filtrer facilement dans Grafana."""
    nom = nom.lower()
    if nom.startswith("mon-"):
        return "monitoring"
    if any(m in nom for m in ("namenode", "datanode", "resourcemanager", "nodemanager")):
        return "hadoop"
    if "spark" in nom:
        return "spark"
    return "autre"


def parser_docker_stats(stats):
    """Une ligne JSON de `docker stats` (déjà décodée) -> métriques système d'un conteneur."""
    mem_utilisee, mem_limite = couple_en_mo(stats.get("MemUsage", "0B / 0B"))
    net_entree, net_sortie = couple_en_mo(stats.get("NetIO", "0B / 0B"))
    disque_lu, disque_ecrit = couple_en_mo(stats.get("BlockIO", "0B / 0B"))
    try:
        processus = int(stats.get("PIDs", "0"))
    except ValueError:
        processus = 0
    return {
        "conteneur": stats["Name"],
        "groupe": groupe_du_conteneur(stats["Name"]),
        "cpu_pct": pourcentage(stats.get("CPUPerc", "0%")),
        "mem_pct": pourcentage(stats.get("MemPerc", "0%")),
        "mem_mo": mem_utilisee,
        "mem_limite_mo": mem_limite,
        "net_entree_mo": net_entree,
        "net_sortie_mo": net_sortie,
        "disque_lu_mo": disque_lu,
        "disque_ecrit_mo": disque_ecrit,
        "processus": processus,
    }


def parser_hdfs(reponse_jmx):
    """Réponse JSON de /jmx (FSNamesystemState) -> métriques HDFS."""
    bean = reponse_jmx["beans"][0]
    total = bean.get("CapacityTotal", 0) or 0
    restant = bean.get("CapacityRemaining", 0) or 0
    return {
        "datanodes_vivants": bean.get("NumLiveDataNodes", 0),
        "datanodes_morts": bean.get("NumDeadDataNodes", 0),
        "capacite_totale_go": round(total / 1024 ** 3, 2),
        "capacite_utilisee_pct": round((total - restant) / total * 100, 2) if total else 0.0,
        "fichiers": bean.get("FilesTotal", 0),
        "blocs": bean.get("BlocksTotal", 0),
        "blocs_sous_repliques": bean.get("UnderReplicatedBlocks", 0),
    }


def parser_yarn(reponse):
    """Réponse JSON de /ws/v1/cluster/metrics -> métriques YARN."""
    m = reponse["clusterMetrics"]
    total = m.get("totalMB", 0) or 0
    return {
        "noeuds_actifs": m.get("activeNodes", 0),
        "noeuds_perdus": m.get("lostNodes", 0),
        "noeuds_defaillants": m.get("unhealthyNodes", 0),
        "apps_en_cours": m.get("appsRunning", 0),
        "apps_echouees": m.get("appsFailed", 0),
        "apps_terminees": m.get("appsCompleted", 0),
        "memoire_totale_mo": total,
        "memoire_allouee_pct": round(m.get("allocatedMB", 0) / total * 100, 2) if total else 0.0,
    }


def parser_spark(reponse, maintenant_ms=None):
    """Applications Spark exécutées sur YARN (API /ws/v1/cluster/apps du ResourceManager) -> métriques Spark."""
    if maintenant_ms is None:
        maintenant_ms = time.time() * 1000
    apps = ((reponse or {}).get("apps") or {}).get("app") or []   # "apps" vaut null quand il n'y en a aucune
    en_cours = [a for a in apps if a.get("state") == "RUNNING"]
    en_attente = [a for a in apps if a.get("state") == "ACCEPTED"]
    attentes = [(maintenant_ms - (a.get("startedTime") or maintenant_ms)) / 1000 for a in en_attente]
    return {
        # application qui attend des ressources depuis le plus longtemps (bloque les suivantes)
        "attente_max_s": round(max(attentes), 1) if attentes else 0.0,
        "apps_en_cours": len(en_cours),
        "apps_en_attente": sum(1 for a in apps if a.get("state") == "ACCEPTED"),
        "conteneurs": sum(a.get("runningContainers", 0) or 0 for a in en_cours),
        "memoire_allouee_mo": sum(a.get("allocatedMB", 0) or 0 for a in en_cours),
        "coeurs_alloues": sum(a.get("allocatedVCores", 0) or 0 for a in en_cours),
    }


def parser_jobs(reponse, fenetre_minutes=15, maintenant_ms=None):
    """Applications Spark terminées (API /ws/v1/cluster/apps) -> bilan des jobs des N dernières minutes."""
    if maintenant_ms is None:
        maintenant_ms = time.time() * 1000
    debut = maintenant_ms - fenetre_minutes * 60 * 1000
    apps = ((reponse or {}).get("apps") or {}).get("app") or []
    recentes = [a for a in apps if (a.get("finishedTime") or 0) >= debut]
    reussies = [a for a in recentes if a.get("finalStatus") == "SUCCEEDED"]
    durees = [a.get("elapsedTime", 0) / 1000 for a in reussies]
    derniere = max(recentes, key=lambda a: a.get("finishedTime") or 0, default=None)
    return {
        # 1 si le job terminé le plus récemment a échoué : repasse à 0 dès qu'un job suivant réussit
        "dernier_job_echoue": int(bool(derniere) and derniere.get("finalStatus") in ("FAILED", "KILLED")),
        "jobs_reussis": len(reussies),
        "jobs_en_echec": sum(1 for a in recentes if a.get("finalStatus") in ("FAILED", "KILLED")),
        "duree_moyenne_s": round(sum(durees) / len(durees), 1) if durees else 0.0,
        "duree_max_s": round(max(durees), 1) if durees else 0.0,
    }


def parser_donnees_hdfs(reponse, budget_mo=1024.0, replication=2):
    """WebHDFS GETCONTENTSUMMARY du dossier /data -> volume des données du projet et part du budget alloué.

    On mesure length (octets vraiment écrits) x réplication, et non spaceConsumed : pendant qu'un job
    écrit, HDFS compte dans spaceConsumed un bloc complet réservé (128 Mo x réplicas) pour chaque fichier
    en cours d'écriture, ce qui crée de faux pics et fausserait la prévision de saturation.
    Si le dossier n'existe pas encore (aucun job lancé), le volume vaut 0.
    """
    resume = (reponse or {}).get("ContentSummary") or {}
    mo = round((resume.get("length") or 0) * replication / 1024 / 1024, 2)
    return {
        "volume_mo": mo,
        "budget_mo": budget_mo,
        "occupation_pct": round(100 * mo / budget_mo, 2) if budget_mo else 0.0,
        "fichiers": resume.get("fileCount", 0) or 0,
    }
