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

# Durée minimale (en secondes) pendant laquelle une condition doit rester vraie avant d'ouvrir une alerte.
# Évite les fausses alertes sur des pics normaux et courts (ex. : la mémoire YARN est pleine PENDANT un job).
# Les règles absentes de ce tableau (pannes : conteneur absent, service injoignable...) alertent immédiatement.
DELAIS_ALERTE = {
    "yarn_memoire_saturee": 120,     # des jobs restent bloqués faute de mémoire
    "blocs_sous_repliques": 60,      # état transitoire normal pendant l'écriture d'un fichier
    "yarn_noeuds_defaillants": 60,
    "cpu_eleve": 60,                 # surcharge qui dure (ex. : pas un simple redémarrage)
    "memoire_elevee": 60,
}


def _liste_env(nom, defaut):
    return [x.strip() for x in os.getenv(nom, defaut).split(",") if x.strip()]


@dataclass
class ConfigRegles:
    seuil_cpu: float = 80.0             # CPU moyen sur 1 min (%)
    seuil_memoire: float = 85.0         # mémoire moyenne sur 1 min (% de la limite du conteneur)
    seuil_disque_hdfs: float = 90.0     # espace HDFS utilisé (%)
    seuil_memoire_yarn: float = 90.0    # mémoire YARN allouée (%)
    seuil_duree_job: float = 300.0      # durée maximale normale d'un job Spark (s)
    seuil_attente_app: float = 300.0    # une application Spark qui attend des ressources plus longtemps est bloquée
    seuil_donnees_hdfs: float = 90.0    # % du budget HDFS des données : limite à ne pas atteindre
    horizon_hdfs_min: float = 60.0      # on prévient si la limite HDFS sera atteinte dans moins de N min
    seuil_memoire_prevision: float = 95.0
    horizon_memoire_min: float = 30.0
    datanodes_attendus: int = 2
    nodemanagers_attendus: int = 2
    conteneurs_attendus: list = field(default_factory=list)

    @classmethod
    def depuis_env(cls):
        return cls(
            seuil_cpu=float(os.getenv("SEUIL_CPU", "80")),
            seuil_memoire=float(os.getenv("SEUIL_MEMOIRE", "85")),
            seuil_disque_hdfs=float(os.getenv("SEUIL_DISQUE_HDFS", "90")),
            seuil_memoire_yarn=float(os.getenv("SEUIL_MEMOIRE_YARN", "90")),
            seuil_duree_job=float(os.getenv("SEUIL_DUREE_JOB", "300")),
            seuil_attente_app=float(os.getenv("SEUIL_ATTENTE_APP", "300")),
            seuil_donnees_hdfs=float(os.getenv("SEUIL_DONNEES_HDFS", "90")),
            horizon_hdfs_min=float(os.getenv("HORIZON_HDFS_MIN", "60")),
            seuil_memoire_prevision=float(os.getenv("SEUIL_MEMOIRE_PREVISION", "95")),
            horizon_memoire_min=float(os.getenv("HORIZON_MEMOIRE_MIN", "30")),
            datanodes_attendus=int(os.getenv("DATANODES_ATTENDUS", "2")),
            nodemanagers_attendus=int(os.getenv("NODEMANAGERS_ATTENDUS", "2")),
            conteneurs_attendus=_liste_env(
                "CONTENEURS_ATTENDUS",
                "namenode,datanode1,datanode2,resourcemanager,nodemanager1,nodemanager2",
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
    delai_s: float = 0.0           # durée pendant laquelle la condition doit rester vraie avant d'alerter

    @property
    def cle(self):
        return (self.source, self.code)


def _regles_du_service(service, m, cfg):
    """Liste des règles d'un service : (code, niveau, valeur, alerte_si, seuil, modèle de message)."""
    if service == "hdfs":
        return [
            ("datanodes_morts", CRITIQUE, m.get("datanodes_morts"), lambda v: v > 0, 0,
             "HDFS signale {v:.0f} DataNode(s) mort(s)"),
            ("datanodes_manquants", CRITIQUE, m.get("datanodes_vivants"), lambda v: v < cfg.datanodes_attendus,
             cfg.datanodes_attendus, "HDFS : {v:.0f} DataNode(s) vivant(s) sur {s:.0f} attendus"),
            ("blocs_sous_repliques", AVERTISSEMENT, m.get("blocs_sous_repliques"), lambda v: v > 0, 0,
             "HDFS : {v:.0f} bloc(s) sous-répliqué(s)"),
            ("disque_hdfs_plein", AVERTISSEMENT, m.get("capacite_utilisee_pct"),
             lambda v: v > cfg.seuil_disque_hdfs, cfg.seuil_disque_hdfs, "HDFS : espace disque utilisé à {v:.1f} %"),
        ]
    if service == "yarn":
        return [
            ("yarn_noeuds_perdus", CRITIQUE, m.get("noeuds_perdus"), lambda v: v > 0, 0,
             "YARN : {v:.0f} NodeManager(s) perdu(s)"),
            ("yarn_noeuds_defaillants", AVERTISSEMENT, m.get("noeuds_defaillants"), lambda v: v > 0, 0,
             "YARN : {v:.0f} NodeManager(s) en mauvaise santé"),
            ("yarn_noeuds_manquants", CRITIQUE, m.get("noeuds_actifs"), lambda v: v < cfg.nodemanagers_attendus,
             cfg.nodemanagers_attendus, "YARN : {v:.0f} NodeManager(s) actif(s) sur {s:.0f} attendus"),
            ("yarn_memoire_saturee", AVERTISSEMENT, m.get("memoire_allouee_pct"),
             lambda v: v > cfg.seuil_memoire_yarn, cfg.seuil_memoire_yarn, "YARN : mémoire allouée à {v:.1f} %"),
        ]
    if service == "spark":
        return [
            ("application_bloquee", AVERTISSEMENT, m.get("attente_max_s"),
             lambda v: v > cfg.seuil_attente_app, cfg.seuil_attente_app,
             "YARN : une application Spark attend des ressources depuis {v:.0f} s (bloquée)"),
        ]
    if service == "jobs":
        return [
            ("jobs_en_echec", AVERTISSEMENT, m.get("dernier_job_echoue"), lambda v: v > 0, 0,
             "Spark : le dernier job s'est terminé en échec"),
            ("jobs_lents", AVERTISSEMENT, m.get("duree_max_s"), lambda v: v > cfg.seuil_duree_job,
             cfg.seuil_duree_job, "Spark : un job a duré {v:.0f} s (normal : moins de {s:.0f} s)"),
        ]
    return []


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
        for code, niveau, valeur, alerte_si, seuil, message in _regles_du_service(service, m, cfg):
            evaluees.add((service, code))
            if valeur is not None and alerte_si(valeur):
                conditions.append(Condition(code, service, niveau, message.format(v=valeur, s=seuil),
                                            float(valeur), float(seuil), delai_s=DELAIS_ALERTE.get(code, 0)))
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
                                    f"CPU moyen de {conteneur} à {cpu_moy:.1f} % sur 1 min", cpu_moy, cfg.seuil_cpu,
                                    delai_s=DELAIS_ALERTE["cpu_eleve"]))
    if mem_pct_moy is not None and mem_pct_moy > cfg.seuil_memoire:
        conditions.append(Condition("memoire_elevee", conteneur, AVERTISSEMENT,
                                    f"Mémoire moyenne de {conteneur} à {mem_pct_moy:.1f} % sur 1 min",
                                    mem_pct_moy, cfg.seuil_memoire, delai_s=DELAIS_ALERTE["memoire_elevee"]))
    return conditions, evaluees


def evaluer_previsions(previsions, services, memoires, instant_s, cfg):
    """Règles PRÉDICTIVES : alerte quand une limite sera atteinte bientôt, AVANT la saturation.

    - données du projet dans HDFS (part du budget alloué) -> action préventive possible (nettoyage) ;
    - mémoire de chaque conteneur (ex. : fuite mémoire lente) -> alerte seulement.
    """
    conditions, evaluees = [], set()
    donnees = services.get("donnees") or {}
    if donnees.get("disponible", 1) and donnees.get("occupation_pct") is not None:
        previsions.ajouter("donnees", "occupation_pct", instant_s, donnees["occupation_pct"])
        evaluees.add(("donnees", "hdfs_saturation_prevue"))
        reste = previsions.secondes_avant("donnees", "occupation_pct", cfg.seuil_donnees_hdfs)
        if reste is not None and reste <= cfg.horizon_hdfs_min * 60:
            conditions.append(Condition(
                "hdfs_saturation_prevue", "donnees", AVERTISSEMENT,
                f"Prévision : les données HDFS atteindront {cfg.seuil_donnees_hdfs:.0f} % de leur budget "
                f"dans environ {reste / 60:.0f} min (actuellement {donnees['occupation_pct']:.1f} %)",
                round(reste / 60, 1), cfg.horizon_hdfs_min, type="prevision"))
    for conteneur, mem_pct in memoires.items():
        previsions.ajouter(conteneur, "mem_pct", instant_s, mem_pct)
        evaluees.add((conteneur, "memoire_saturation_prevue"))
        reste = previsions.secondes_avant(conteneur, "mem_pct", cfg.seuil_memoire_prevision)
        if reste is not None and 0 < reste <= cfg.horizon_memoire_min * 60:
            conditions.append(Condition(
                "memoire_saturation_prevue", conteneur, AVERTISSEMENT,
                f"Prévision : la mémoire de {conteneur} atteindra {cfg.seuil_memoire_prevision:.0f} % "
                f"dans environ {reste / 60:.0f} min (actuellement {mem_pct:.1f} %)",
                round(reste / 60, 1), cfg.horizon_memoire_min, type="prevision", delai_s=60))
    return conditions, evaluees
