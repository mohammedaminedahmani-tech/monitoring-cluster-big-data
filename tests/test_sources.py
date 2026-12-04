"""Tests du filtrage des conteneurs dans la collecte `docker stats`."""
import json
import subprocess

from collector import sources


def _faux_docker_stats(noms):
    lignes = "\n".join(json.dumps({"Name": n, "CPUPerc": "1%", "MemPerc": "2%"}) for n in noms)
    return subprocess.CompletedProcess(args=[], returncode=0, stdout=lignes, stderr="")


def test_conteneurs_sans_nom_et_ignores_ecartes(monkeypatch):
    noms = ["namenode", "--", "monitoring-ml-trainer-run-abc", "mon-kafka-init", "datanode1"]
    monkeypatch.setattr(sources.subprocess, "run", lambda *a, **k: _faux_docker_stats(noms))
    assert [m["conteneur"] for m in sources.collecter_systeme()] == ["namenode", "datanode1"]


def test_docker_stats_en_echec(monkeypatch):
    echec = subprocess.CompletedProcess(args=[], returncode=1, stdout="", stderr="daemon injoignable")
    monkeypatch.setattr(sources.subprocess, "run", lambda *a, **k: echec)
    assert sources.collecter_systeme() == []
