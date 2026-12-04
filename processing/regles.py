"""Règles d'alerte du monitoring.

Fonctions "pures" : elles reçoivent des dictionnaires Python et renvoient
  - la liste des conditions d'alerte actuellement vraies,
  - l'ensemble des clés (source, code) qui ont été évaluées.
Une alerte ouverte dont la clé a été évaluée mais n'est plus vraie sera marquée RÉSOLUE.
"""
import os
from dataclasses import dataclass, field
from typing import Optional

CRITIQUE = "CRITIQUE"
AVERTISSEMENT = "AVERTISSEMENT"


def _liste_env(nom, defaut):
    return [x.strip() for x in os.getenv(nom, defaut).split(",") if x.strip()]


@dataclass
class ConfigRegles:
    seuil_cpu: float = 80.0             # CPU moyen sur 1 min (%)
    seuil_memoire: float = 85.0         # mémoire moyenne sur 1 min (% de la limite du conteneur)
    seuil_disque_hdfs: float = 90.0     # espace HDFS utilisé (%)
    seuil_memoire_yarn: float = 90.0    # mémoire YARN allouée (%)
    datanodes_attendus: int = 2
    nodemanagers_attendus: int = 1
    workers_attendus: int = 1
    conteneurs_attendus: list = field(default_factory=list)

    @classmethod
    def depuis_env(cls):
        return cls(
            seuil_cpu=float(os.getenv("SEUIL_CPU", "80")),
            seuil_memoire=float(os.getenv("SEUIL_MEMOIRE", "85")),
            seuil_disque_hdfs=float(os.getenv("SEUIL_DISQUE_HDFS", "90")),
            seuil_memoire_yarn=float(os.getenv("SEUIL_MEMOIRE_YARN", "90")),
            datanodes_attendus=int(os.getenv("DATANODES_ATTENDUS", "2")),
            nodemanagers_attendus=int(os.getenv("NODEMANAGERS_ATTENDUS", "1")),
            workers_attendus=int(os.getenv("WORKERS_ATTENDUS", "1")),
            conteneurs_attendus=_liste_env(
                "CONTENEURS_ATTENDUS",
                "namenode,datanode1,datanode2,resourcemanager,nodemanager,spark-master,tp-spark-spark-worker-1",
            ),
        )


@dataclass(frozen=True)
class Condition:
    code: str
    source: str
    niveau: str
    message: str
    valeur: Optional[float] = None
    seuil: Optional[float] = None
    type: str = "regle"            # "regle" (seuil fixe) ou "anomalie" (modèle de ML)

    @property
    def cle(self):
        return (self.source, self.code)


# Codes des règles évaluées pour chaque service lorsqu'il répond
CODES_SERVICES = {
    "hdfs": ["datanodes_morts", "datanodes_manquants", "blocs_sous_repliques", "disque_hdfs_plein"],
    "yarn": ["yarn_noeuds_perdus", "yarn_noeuds_defaillants", "yarn_noeuds_manquants", "yarn_memoire_saturee"],
    "spark": ["spark_master_mort", "spark_workers_manquants"],
}


def evaluer_services(derniers, cfg):
    """derniers = {"hdfs": {"disponible": 1.0, "datanodes_vivants": 2.0, ...}, "yarn": {...}, "spark": {...}}"""
    conditions, evaluees = [], set()
    for service, m in derniers.items():
        evaluees.add((service, "service_injoignable"))
        if m.get("disponible", 1) == 0:
            # service tombé : on ne peut pas juger ses autres métriques
            conditions.append(Condition("service_injoignable", service, CRITIQUE,
                                        f"Le service {service.upper()} ne répond plus", 0, 1))
            continue
        evaluees.update((service, code) for code in CODES_SERVICES.get(service, []))

        def si(test, code, niveau, message, valeur, seuil):
            if valeur is not None and test:
                conditions.append(Condition(code, service, niveau, message, float(valeur), float(seuil)))

        if service == "hdfs":
            morts, vivants = m.get("datanodes_morts"), m.get("datanodes_vivants")
            si(morts is not None and morts > 0, "datanodes_morts", CRITIQUE,
               f"HDFS signale {morts:.0f} DataNode(s) mort(s)" if morts else "", morts, 0)
            si(vivants is not None and vivants < cfg.datanodes_attendus, "datanodes_manquants", CRITIQUE,
               f"HDFS : {vivants:.0f} DataNode(s) vivant(s) sur {cfg.datanodes_attendus} attendus" if vivants is not None else "",
               vivants, cfg.datanodes_attendus)
            sous = m.get("blocs_sous_repliques")
            si(sous is not None and sous > 0, "blocs_sous_repliques", AVERTISSEMENT,
               f"HDFS : {sous:.0f} bloc(s) sous-répliqué(s)" if sous else "", sous, 0)
            disque = m.get("capacite_utilisee_pct")
            si(disque is not None and disque > cfg.seuil_disque_hdfs, "disque_hdfs_plein", AVERTISSEMENT,
               f"HDFS : espace disque utilisé à {disque:.1f} %" if disque is not None else "", disque, cfg.seuil_disque_hdfs)

        elif service == "yarn":
            perdus, defaillants = m.get("noeuds_perdus"), m.get("noeuds_defaillants")
            actifs, memoire = m.get("noeuds_actifs"), m.get("memoire_allouee_pct")
            si(perdus is not None and perdus > 0, "yarn_noeuds_perdus", CRITIQUE,
               f"YARN : {perdus:.0f} NodeManager(s) perdu(s)" if perdus else "", perdus, 0)
            si(defaillants is not None and defaillants > 0, "yarn_noeuds_defaillants", AVERTISSEMENT,
               f"YARN : {defaillants:.0f} NodeManager(s) en mauvaise santé" if defaillants else "", defaillants, 0)
            si(actifs is not None and actifs < cfg.nodemanagers_attendus, "yarn_noeuds_manquants", CRITIQUE,
               f"YARN : {actifs:.0f} NodeManager(s) actif(s) sur {cfg.nodemanagers_attendus} attendus" if actifs is not None else "",
               actifs, cfg.nodemanagers_attendus)
            si(memoire is not None and memoire > cfg.seuil_memoire_yarn, "yarn_memoire_saturee", AVERTISSEMENT,
               f"YARN : mémoire allouée à {memoire:.1f} %" if memoire is not None else "", memoire, cfg.seuil_memoire_yarn)

        elif service == "spark":
            master, workers = m.get("master_vivant"), m.get("workers_vivants")
            si(master is not None and master == 0, "spark_master_mort", CRITIQUE,
               "Spark : le Master n'est plus ALIVE", master, 1)
            si(workers is not None and workers < cfg.workers_attendus, "spark_workers_manquants", CRITIQUE,
               f"Spark : {workers:.0f} worker(s) vivant(s) sur {cfg.workers_attendus} attendus" if workers is not None else "",
               workers, cfg.workers_attendus)

    return conditions, evaluees


def evaluer_presence(conteneurs_vus, cfg):
    """Un conteneur attendu qui ne remonte plus de mesures est probablement arrêté."""
    conditions, evaluees = [], set()
    for c in cfg.conteneurs_attendus:
        evaluees.add((c, "conteneur_absent"))
        if c not in conteneurs_vus:
            conditions.append(Condition("conteneur_absent", c, CRITIQUE,
                                        f"Le conteneur {c} ne remonte plus de mesures (arrêté ?)", 0, 1))
    return conditions, evaluees


def evaluer_fenetre(conteneur, cpu_moy, mem_pct_moy, cfg):
    """Règles sur une fenêtre d'une minute : on alerte sur une surcharge durable, pas sur un pic isolé."""
    conditions = []
    evaluees = {(conteneur, "cpu_eleve"), (conteneur, "memoire_elevee")}
    if cpu_moy is not None and cpu_moy > cfg.seuil_cpu:
        conditions.append(Condition("cpu_eleve", conteneur, AVERTISSEMENT,
                                    f"CPU moyen de {conteneur} à {cpu_moy:.1f} % sur 1 min", cpu_moy, cfg.seuil_cpu))
    if mem_pct_moy is not None and mem_pct_moy > cfg.seuil_memoire:
        conditions.append(Condition("memoire_elevee", conteneur, AVERTISSEMENT,
                                    f"Mémoire moyenne de {conteneur} à {mem_pct_moy:.1f} % sur 1 min",
                                    mem_pct_moy, cfg.seuil_memoire))
    return conditions, evaluees
