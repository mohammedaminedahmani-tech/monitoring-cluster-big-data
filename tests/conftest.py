"""Configuration commune des tests : rend importables les modules du projet."""
import os
import sys

RACINE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
for dossier in (RACINE, os.path.join(RACINE, "processing"), os.path.join(RACINE, "ml")):
    if dossier not in sys.path:
        sys.path.insert(0, dossier)
