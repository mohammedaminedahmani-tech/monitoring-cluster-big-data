"""Prévision de saturation : on suit la TENDANCE d'une mesure pour savoir QUAND elle atteindra sa limite.

Méthode : régression linéaire (moindres carrés) sur les points de la dernière heure.
    valeur(t) ≈ a·t + b   ->   temps restant avant le seuil = (seuil - valeur actuelle) / a
On ne prévoit que si :
  - la mesure est suivie depuis assez longtemps (au moins 10 min) ;
  - elle augmente vraiment (pente > 0) ;
  - la droite décrit bien les points (coefficient de détermination R² suffisant), pour ne pas
    extrapoler une mesure qui ne fait qu'osciller.
"""
from collections import defaultdict, deque


class Tendance:
    def __init__(self, fenetre_s=3600, duree_min_s=600, r2_min=0.6):
        self.fenetre_s = fenetre_s
        self.duree_min_s = duree_min_s
        self.r2_min = r2_min
        self.points = deque()            # (instant en secondes, valeur)

    def ajouter(self, instant_s, valeur):
        if valeur is None:
            return
        self.points.append((instant_s, float(valeur)))
        while self.points and self.points[0][0] < instant_s - self.fenetre_s:
            self.points.popleft()

    def droite(self):
        """(pente par seconde, R²) de la régression linéaire, ou None si pas assez de recul."""
        if len(self.points) < 5 or self.points[-1][0] - self.points[0][0] < self.duree_min_s:
            return None
        n = len(self.points)
        mt = sum(t for t, _ in self.points) / n
        mv = sum(v for _, v in self.points) / n
        stt = sum((t - mt) ** 2 for t, _ in self.points)
        stv = sum((t - mt) * (v - mv) for t, v in self.points)
        svv = sum((v - mv) ** 2 for _, v in self.points)
        if stt == 0:
            return None
        pente = stv / stt
        r2 = (stv * stv) / (stt * svv) if svv else 0.0
        return pente, r2

    def secondes_avant(self, seuil):
        """Temps estimé (s) avant que la mesure atteigne `seuil`, ou None si aucune saturation n'est prévue."""
        resultat = self.droite()
        if resultat is None or not self.points:
            return None
        pente, r2 = resultat
        actuelle = self.points[-1][1]
        if actuelle >= seuil:
            return 0.0
        if pente <= 0 or r2 < self.r2_min:
            return None
        return (seuil - actuelle) / pente


class Previsions:
    """Ensemble de tendances indexées par (source, mesure)."""

    def __init__(self, **options):
        self.tendances = defaultdict(lambda: Tendance(**options))

    def ajouter(self, source, mesure, instant_s, valeur):
        self.tendances[(source, mesure)].ajouter(instant_s, valeur)

    def secondes_avant(self, source, mesure, seuil):
        if (source, mesure) not in self.tendances:
            return None
        return self.tendances[(source, mesure)].secondes_avant(seuil)
