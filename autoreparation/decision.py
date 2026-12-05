"""Logique de décision de l'auto-réparation (fonctions pures, testées sans Docker ni Kafka).

Principe : à chaque alerte qui le permet, on choisit UNE action sur UN conteneur du cluster.
  1. conteneur_absent        -> "start"          : redémarre le conteneur arrêté ;
  2. service_injoignable     -> "restart"        : redémarre le conteneur qui porte le service ;
  3. jobs_en_echec           -> "relancer_jobs"  : relance une fois le cycle de jobs Spark ;
  4. application_bloquee     -> "debloquer_yarn" : arrête l'application Spark bloquée qui retient YARN ;
  5. hdfs_saturation_prevue  -> "nettoyer_hdfs"  : supprime les plus anciens lots AVANT la saturation.
     Garde-fou : si des jobs Spark tournent, le nettoyage est reporté (il ne doit pas supprimer des
     fichiers en cours de lecture et provoquer un échec de job), au plus MAX_REPORTS fois.
Les autres alertes (surcharge CPU/mémoire, anomalie ML) ne sont pas réparées automatiquement : leur cause
peut être un vrai travail en cours, qu'il ne faut pas interrompre à l'aveugle. Elles restent pour un humain.
"""
import os
from dataclasses import dataclass, field

# Service surveillé -> conteneur qui le porte
CONTENEUR_DU_SERVICE = {"hdfs": "namenode", "yarn": "resourcemanager", "spark": "resourcemanager"}


def _liste_env(nom, defaut):
    return [x.strip() for x in os.getenv(nom, defaut).split(",") if x.strip()]


@dataclass
class ConfigReparation:
    active: bool = True
    delai_s: float = 30.0                 # attente avant d'agir (le problème peut disparaître seul)
    verification_s: float = 120.0         # délai avant de vérifier qu'une réparation a fonctionné
    max_tentatives: int = 3               # par conteneur et par heure, ensuite on laisse la main à un humain
    conteneurs_reparables: list = field(default_factory=lambda: [
        "namenode", "datanode1", "datanode2", "resourcemanager", "nodemanager1", "nodemanager2", "spark-client"])

    @classmethod
    def depuis_env(cls):
        return cls(
            active=os.getenv("AUTOREPARATION_ACTIVE", "true").lower() in ("1", "true", "oui", "yes"),
            delai_s=float(os.getenv("AUTOREPARATION_DELAI", "30")),
            verification_s=float(os.getenv("AUTOREPARATION_VERIFICATION", "120")),
            max_tentatives=int(os.getenv("AUTOREPARATION_MAX_TENTATIVES", "3")),
            conteneurs_reparables=_liste_env(
                "CONTENEURS_REPARABLES",
                "namenode,datanode1,datanode2,resourcemanager,nodemanager1,nodemanager2,spark-client"),
        )


@dataclass(frozen=True)
class Action:
    commande: str        # "start" ou "restart"
    conteneur: str
    raison: str


def action_pour(source, code, cfg):
    """Action de réparation adaptée à une alerte, ou None si elle ne se répare pas automatiquement."""
    if code == "conteneur_absent":
        conteneur, commande, raison = source, "start", f"le conteneur {source} est arrêté"
    elif code == "service_injoignable" and source in CONTENEUR_DU_SERVICE:
        conteneur = CONTENEUR_DU_SERVICE[source]
        commande, raison = "restart", f"le service {source.upper()} ne répond plus"
    elif code == "jobs_en_echec":
        conteneur, commande, raison = "spark-client", "relancer_jobs", "le dernier job Spark a échoué"
    elif code == "application_bloquee":
        conteneur, commande = "resourcemanager", "debloquer_yarn"
        raison = "une application Spark bloque YARN en attendant des ressources"
    elif code == "hdfs_saturation_prevue":
        conteneur, commande, raison = "namenode", "nettoyer_hdfs", "saturation de HDFS prévue (action préventive)"
    else:
        return None
    if conteneur not in cfg.conteneurs_reparables:
        return None
    return Action(commande, conteneur, raison)


def decider(source, code, tentatives_recentes, cfg):
    """Retourne ("agir", Action), ("abandonner", Action) ou ("ignorer", None)."""
    if not cfg.active:
        return "ignorer", None
    action = action_pour(source, code, cfg)
    if action is None:
        return "ignorer", None
    if tentatives_recentes >= cfg.max_tentatives:
        return "abandonner", action          # garde-fou : pas de boucle infinie de redémarrages
    return "agir", action


def reporter_nettoyage(jobs_en_cours, reports_deja_faits, max_reports=10):
    """True s'il faut attendre la fin des jobs Spark avant de nettoyer HDFS.

    Une réparation ne doit pas en casser une autre : supprimer des lots pendant qu'un job les lit le ferait
    échouer. Mais la saturation reste prioritaire : après max_reports reports, on nettoie quand même.
    """
    return jobs_en_cours > 0 and reports_deja_faits < max_reports
