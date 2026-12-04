"""Branchement du modèle de détection d'anomalies (dossier ml/) dans le streaming.

- charge le modèle entraîné (modeles/modele_anomalies.json) ;
- le RECHARGE automatiquement si le fichier change (nouvel entraînement) : pas besoin
  de redémarrer le streaming après un réentraînement ;
- transforme un score > 1 en condition d'alerte de type "anomalie".
"""
import logging
import os
import sys

sys.path.append(os.getenv("DOSSIER_ML", "/opt/ml"))
from anomalies import DetecteurAnomalies  # noqa: E402  (module du dossier ml/)
from regles import AVERTISSEMENT, Condition  # noqa: E402

log = logging.getLogger("detection_ml")

LIBELLES = {"cpu_moy": "CPU moyen", "cpu_max": "CPU max", "mem_pct_moy": "mémoire"}


class DetectionML:
    def __init__(self, chemin=None):
        self.chemin = chemin or os.path.join(os.getenv("DOSSIER_MODELES", "/opt/modeles"), "modele_anomalies.json")
        self.detecteur = None
        self.date_fichier = None
        self.recharger_si_besoin()

    def recharger_si_besoin(self):
        """Charge le modèle au démarrage, puis le recharge si le fichier a été modifié."""
        if not os.path.exists(self.chemin):
            if self.detecteur is None:
                log.warning("Aucun modèle d'anomalies (%s) : détection ML désactivée", self.chemin)
            return
        date = os.path.getmtime(self.chemin)
        if date != self.date_fichier:
            try:
                self.detecteur = DetecteurAnomalies.charger(self.chemin)
                self.date_fichier = date
                log.info("Modèle d'anomalies chargé (entraîné le %s, %d conteneurs)",
                         self.detecteur.modele.get("entraine_le"), len(self.detecteur.profils))
            except Exception as erreur:
                log.error("Modèle d'anomalies illisible : %s", erreur)

    def scorer(self, conteneur, cpu_moy, cpu_max, mem_pct_moy):
        if self.detecteur is None:
            return None, None
        return self.detecteur.score(conteneur, cpu_moy, cpu_max, mem_pct_moy)

    def evaluer(self, conteneur, cpu_moy, cpu_max, mem_pct_moy):
        """Retourne (conditions, clés évaluées, score) pour la fenêtre la plus récente d'un conteneur."""
        score, indicateur = self.scorer(conteneur, cpu_moy, cpu_max, mem_pct_moy)
        if score is None:
            return [], set(), None
        evaluees = {(conteneur, "anomalie_comportement")}
        if score <= 1:
            return [], evaluees, score
        valeur = {"cpu_moy": cpu_moy, "cpu_max": cpu_max, "mem_pct_moy": mem_pct_moy}[indicateur]
        habituel = self.detecteur.habituel(conteneur, indicateur)
        message = (f"Comportement inhabituel de {conteneur} : {LIBELLES[indicateur]} à {valeur:.1f} % "
                   f"(habituel {habituel:.1f} %), score {score:.1f}")
        return [Condition("anomalie_comportement", conteneur, AVERTISSEMENT, message,
                          score, 1.0, type="anomalie")], evaluees, score
