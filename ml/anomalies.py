"""Détecteur d'anomalies : applique le modèle entraîné par entrainement.py.

Le modèle se compose de deux parties apprises sur l'historique :
  1. un PROFIL par conteneur : valeur habituelle (médiane) et variation habituelle (MAD)
     de chaque indicateur ; il sert à mesurer l'écart au comportement habituel ;
  2. un modèle KMEANS (Spark MLlib) appris sur ces écarts : il connaît les états
     "typiques" du cluster. Plus une fenêtre est loin de tous les centres, plus elle est anormale.

Le score est normalisé par le seuil PROPRE à chaque conteneur : score > 1 signifie
"plus éloigné que 99,5 % des situations observées pour ce conteneur", donc anomalie.
Ce module n'utilise que numpy : il est léger et facile à tester.
"""
import json

import numpy as np

INDICATEURS = ["cpu_moy", "cpu_max", "mem_pct_moy"]


class DetecteurAnomalies:
    def __init__(self, modele):
        self.modele = modele
        self.profils = modele["profils"]                       # {conteneur: {indicateur: {"mediane", "echelle"}}}
        self.centres = np.array(modele["centres"], dtype=float)
        self.seuil = float(modele["seuil_distance"])                 # seuil global (secours)
        self.seuils = modele.get("seuils_conteneurs", {})            # seuil propre à chaque conteneur

    @classmethod
    def charger(cls, chemin):
        with open(chemin, encoding="utf-8") as f:
            return cls(json.load(f))

    def connait(self, conteneur):
        return conteneur in self.profils

    def ecarts(self, conteneur, valeurs):
        """Écart de chaque indicateur à la valeur habituelle du conteneur, en nombre d'"échelles"."""
        p = self.profils[conteneur]
        return np.array([(valeurs[i] - p[i]["mediane"]) / p[i]["echelle"] for i in INDICATEURS], dtype=float)

    def score(self, conteneur, cpu_moy, cpu_max, mem_pct_moy):
        """Retourne (score normalisé, indicateur le plus anormal) ou (None, None) si conteneur inconnu."""
        if not self.connait(conteneur) or None in (cpu_moy, cpu_max, mem_pct_moy):
            return None, None
        e = self.ecarts(conteneur, {"cpu_moy": cpu_moy, "cpu_max": cpu_max, "mem_pct_moy": mem_pct_moy})
        distance = float(np.min(np.linalg.norm(self.centres - e, axis=1)))
        principal = INDICATEURS[int(np.argmax(np.abs(e)))]
        return round(distance / self.seuils.get(conteneur, self.seuil), 3), principal

    def habituel(self, conteneur, indicateur):
        return self.profils[conteneur][indicateur]["mediane"]
