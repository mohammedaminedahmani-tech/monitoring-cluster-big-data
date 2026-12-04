# Monitoring intelligent d'un cluster Big Data

[![CI](https://github.com/mohammedaminedahmani-tech/monitoring-cluster-big-data/actions/workflows/ci.yml/badge.svg)](https://github.com/mohammedaminedahmani-tech/monitoring-cluster-big-data/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/Python-3.12-blue)
![Spark](https://img.shields.io/badge/Spark-3.5.5-orange)
![Kafka](https://img.shields.io/badge/Kafka-7.5-black)
![Grafana](https://img.shields.io/badge/Grafana-11.3-F46800)

Plateforme de supervision en temps réel d'un cluster **Hadoop + Spark** : collecte des métriques,
transport par **Kafka**, traitement par **Spark Structured Streaming**, alertes par **règles** et par
**détection d'anomalies (machine learning)**, stockage **PostgreSQL** et tableau de bord **Grafana**.
L'ensemble est conteneurisé, testé et vérifié automatiquement par une **CI GitHub Actions**.

> Projet de module Big Data Analytics — ENSA Fès — 3IACN — 2026/2027
> Auteur : Mohammed Amine Dahmani

---

## 1. Problématique

Un cluster Big Data compte de nombreux nœuds et services (NameNode, DataNodes, YARN, Spark Master,
Workers). Une panne ou une surcharge (DataNode arrêté, CPU saturé, worker perdu) dégrade tout le cluster,
et les seuils fixes classiques génèrent soit trop d'alertes, soit pas assez.

**Objectif :** collecter en continu l'état du cluster, l'analyser en temps réel, détecter les pannes et
les comportements anormaux, et les présenter dans un tableau de bord unique.

## 2. Architecture

```
┌──────────────────── CLUSTER SURVEILLÉ ─────────────────────┐
│ Hadoop : NameNode, DataNodes, ResourceManager, NodeManager  │
│ Spark  : Master, Workers                                    │
└───────────────┬─────────────────────────────────────────────┘
                │ docker stats (socket Docker) + API REST/JMX des services
                ▼
 1. COLLECTE     mon-collector (Python, conteneur)  — toutes les 5 s
                ▼
 2. TRANSPORT    Apache Kafka — topics `metrics` et `alerts` (3 partitions, rétention 24 h)
                ▼
 3. TRAITEMENT   mon-spark-processor (Spark Structured Streaming)
                 • ingestion des mesures brutes (micro-batch de 10 s)
                 • fenêtres glissantes d'1 min (pas de 30 s, watermark 30 s)
                 • règles d'alerte : service injoignable, nœud manquant, conteneur absent, surcharge
                 • détection d'anomalies : score ML par conteneur (> 1 = anomalie)
                ▼
 4. STOCKAGE     PostgreSQL — mesures, fenêtres agrégées + score, métriques services, alertes
                ▼
 5. RESTITUTION  Grafana — dashboard provisionné "as code" (23 panneaux, annotations d'alertes)

 ML (hors ligne) ml-trainer : KMeans (Spark MLlib) entraîné sur l'historique PostgreSQL
                 -> modeles/modele_anomalies.json, rechargé à chaud par le streaming
```

## 3. Métriques collectées

| Niveau | Source | Exemples |
|---|---|---|
| Système (par conteneur) | `docker stats` | CPU %, mémoire %, réseau, disque, nombre de processus |
| HDFS | NameNode JMX (`:9870/jmx`) | capacité utilisée, DataNodes vivants/morts, blocs manquants |
| YARN | ResourceManager REST (`:8088/ws/v1/cluster/metrics`) | NodeManagers actifs, applications, mémoire allouée |
| Spark | Master JSON (`:8080/json`) | workers vivants, cœurs utilisés, applications |

Détail et valeurs observées au repos : [`docs/metriques.md`](docs/metriques.md).

## 4. Alertes

Chaque alerte a un **cycle de vie** : elle est ouverte **une seule fois** (`OUVERTE`), puis passe à
`RESOLUE` avec sa date de résolution dès que la condition disparaît. Elle est aussi publiée sur le
topic Kafka `alerts`.

| Type | Exemples | Délai de détection |
|---|---|---|
| 📏 Règles d'état | service injoignable, DataNode / NodeManager / worker manquant, conteneur absent | ~10 s |
| 📏 Règles de surcharge | CPU moyen > 80 % ou mémoire moyenne > 85 % sur 1 min | ~30 s – 1 min |
| 🤖 Anomalie (ML) | comportement inhabituel **pour ce conteneur** (même sous les seuils fixes) | ~30 s – 1 min |

**Détection d'anomalies :** chaque conteneur est comparé à **son propre profil habituel**
(médiane / MAD), puis un KMeans (k choisi par silhouette) apprend les états normaux du cluster.
Le seuil de chaque conteneur est fixé par la règle de Tukey (Q3 + 3·IQR, minimum 3).
Le score normalisé vaut > 1 en cas d'anomalie.

## 5. Stack technique

| Domaine | Outils |
|---|---|
| Big Data | Hadoop 3.4, Spark 3.5.5 (Structured Streaming, MLlib), Kafka (Confluent 7.5) |
| Stockage | PostgreSQL 16 |
| Visualisation | Grafana 11.3 (provisioning des datasources et dashboards) |
| DevOps | Docker, Docker Compose (healthchecks, profils, limites mémoire), Git/GitHub, GitHub Actions, pytest, flake8 |

## 6. Démarrage rapide

**Prérequis :** Docker Desktop, et le cluster Hadoop + Spark démarré, avec ses interfaces publiées
sur l'hôte (`9870`, `8088`, `8080`).

```bash
# 1. Configuration
cp .env.example .env          # puis changer les mots de passe

# 2. Toute la plateforme (Kafka, PostgreSQL, Grafana, collecteur, streaming)
docker compose up -d --build

# 3. Après ~1 h de collecte : entraîner le modèle de détection d'anomalies
docker compose --profile ml run --rm ml-trainer
#    (le streaming recharge le modèle automatiquement, sans redémarrage)
```

| Interface | Adresse |
|---|---|
| Grafana (dashboard « Monitoring du cluster Big Data ») | http://localhost:3000 |
| Spark UI du streaming | http://localhost:4041 |
| PostgreSQL | `localhost:5432` |
| Kafka (depuis l'hôte) | `localhost:9092` |

Vérifications utiles :

```bash
docker compose ps                         # état et santé des conteneurs
docker logs -f mon-collector              # collecte toutes les 5 s
docker logs -f mon-spark-processor        # micro-batchs et fenêtres
```

## 7. Tests et qualité

```bash
pip install -r requirements-dev.txt
python -m pytest -v      # 33 tests : parsers, règles, ML, cycle de vie des alertes
python -m flake8         # style et qualité du code
```

À chaque `push`, la **CI GitHub Actions** ([`.github/workflows/ci.yml`](.github/workflows/ci.yml)) :
1. lance flake8 et pytest ;
2. valide `docker-compose.yml` ;
3. construit les images du processeur Spark et du collecteur.

## 8. Structure du dépôt

```
Projet-Monitoring/
├── docker-compose.yml        # toute la plateforme (+ profil "ml" pour l'entraînement)
├── .env.example              # configuration (ports, mots de passe, seuils)
├── collector/                # collecte docker stats + API Hadoop/YARN/Spark -> Kafka (+ Dockerfile)
├── processing/               # Spark Structured Streaming, règles, alertes, score ML (+ Dockerfile)
├── ml/                       # entraînement KMeans et détecteur d'anomalies
├── sql/                      # schéma PostgreSQL (init.sql) et migrations
├── grafana/                  # datasource et dashboard provisionnés
├── tests/                    # tests unitaires (pytest)
├── docs/                     # spécification des métriques
└── .github/workflows/ci.yml  # intégration continue
```

## 9. Feuille de route

| Phase | Contenu | État |
|---|---|---|
| 0 | Cadrage, architecture, structure du dépôt, Git | ✅ |
| 1 | Infrastructure Docker : Kafka, PostgreSQL, Grafana | ✅ |
| 2 | Collecteur : métriques système + services Hadoop/Spark -> Kafka | ✅ |
| 3 | Spark Structured Streaming : ingestion et fenêtres glissantes | ✅ |
| 4 | Règles d'alerte et cycle de vie des alertes | ✅ |
| 5 | Dashboard Grafana provisionné | ✅ |
| 6 | Détection d'anomalies (KMeans, seuils par conteneur) | ✅ |
| 7 | DevOps : tests, flake8, CI GitHub Actions, collecteur conteneurisé | ✅ |
| 8 | Scénarios de démonstration et rapport | 🔄 |

**Scénarios validés :** arrêt d'un DataNode (alerte CRITIQUE en ~10 s, contre ~10 min pour que HDFS le
déclare mort), puis résolution automatique au redémarrage ; surcharge CPU d'un DataNode (anomalie ML puis
règle de seuil, toutes deux résolues après l'arrêt de la charge).

## 10. Améliorations possibles

- Réentraînement périodique du modèle, pour suivre la dérive des données (*data drift*).
- Notifications (Grafana Alerting, email, Telegram).
- Résolution automatique des alertes de conteneurs supprimés définitivement.
- Archivage de l'historique en Parquet pour l'entraînement à grande échelle.