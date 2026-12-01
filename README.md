# Monitoring intelligent d'un cluster Big Data

Plateforme de supervision en temps réel d'un cluster **Hadoop + Spark**, avec détection
automatique d'anomalies par **machine learning**, construite sur une architecture
**Kafka + Spark Structured Streaming** et déployée avec des pratiques **DevOps**.

> Projet de module Big Data Analytics — ENSA Fès — 3IACN — 2026/2027
> Auteur : Mohammed Amine Dahmani

---

## 1. Problématique

Un cluster Big Data compte de nombreux nœuds et services (NameNode, DataNodes, YARN,
Spark Master, Workers). Une panne ou une surcharge (DataNode arrêté, mémoire saturée,
job bloqué) dégrade tout le cluster. Les seuils fixes classiques génèrent soit trop
d'alertes, soit pas assez.

**Objectif :** collecter en continu l'état du cluster, l'analyser en temps réel, détecter
les comportements anormaux et alerter l'administrateur, avec un tableau de bord unique.

## 2. Architecture

```
┌──────────────────── CLUSTER SURVEILLÉ ────────────────────┐
│ Hadoop : NameNode, DataNodes, ResourceManager, NodeManager │
│ Spark  : Master, Workers                                    │
└───────────────┬────────────────────────────────────────────┘
                │ docker stats + API REST/JMX des services
                ▼
 1. COLLECTE     collector (Python)  — métriques système et métriques services
                ▼
 2. TRANSPORT    Apache Kafka        — topics : metrics, alerts
                ▼
 3. TRAITEMENT   Spark Structured Streaming
                 • agrégations par fenêtre glissante
                 • règles d'alerte (seuils)
                 • détection d'anomalies (modèle ML entraîné sur l'état normal)
                ▼
 4. STOCKAGE     PostgreSQL (temps réel)  +  Parquet (historique, entraînement ML)
                ▼
 5. RESTITUTION  Grafana — tableaux de bord et alertes (email / Telegram)
```

## 3. Métriques collectées

| Niveau | Source | Exemples |
|---|---|---|
| Système (par conteneur) | `docker stats` | CPU %, mémoire %, réseau, nombre de processus |
| HDFS | NameNode JMX (`:9870/jmx`) | capacité utilisée, DataNodes vivants/morts, blocs manquants |
| YARN | ResourceManager REST (`:8088/ws/v1/cluster/metrics`) | applications en cours/échouées, mémoire allouée |
| Spark | Master JSON (`:8080/json`) | workers vivants, cœurs utilisés, applications |

## 4. Stack technique

| Domaine | Outils |
|---|---|
| Big Data | Hadoop 3.4, Spark 3.5.5 (Structured Streaming, MLlib), Kafka 7.5 (Confluent) |
| Stockage | PostgreSQL, Parquet |
| Visualisation | Grafana |
| DevOps | Docker, Docker Compose, Git/GitHub, GitHub Actions (CI), pytest, flake8, Makefile |

## 5. Structure du dépôt

```
Projet-Monitoring/
├── README.md
├── docker-compose.yml       # stack de monitoring (Kafka, Spark, PostgreSQL, Grafana)
├── .env.example             # configuration (ports, seuils, intervalles)
├── collector/               # collecte des métriques -> Kafka
├── processing/              # jobs Spark Structured Streaming
├── ml/                      # entraînement du modèle de détection d'anomalies
├── grafana/                 # dashboards et datasources provisionnés
├── tests/                   # tests unitaires (pytest)
├── docs/                    # architecture, rapport, captures
└── .github/workflows/       # intégration continue
```

## 6. Feuille de route

| Phase | Contenu | État |
|---|---|---|
| 0 | Cadrage, architecture, structure du dépôt, Git | ✅ Réalisé |
| 1 | Collecteur : métriques système + services Hadoop/Spark -> Kafka | 🔄 En cours |
| 2 | Spark Streaming : agrégations par fenêtre + règles d'alerte | ⏳ À faire |
| 3 | Stockage PostgreSQL + historique Parquet | ⏳ À faire |
| 4 | Dashboards Grafana + alerting | ⏳ À faire |
| 5 | Détection d'anomalies ML (KMeans / score d'écart) | ⏳ À faire |
| 6 | DevOps : tests, CI GitHub Actions, conteneurisation du collecteur | ⏳ À faire |
| 7 | Scénarios de démonstration (panne DataNode, surcharge CPU) + rapport | ⏳ À faire |

## 7. Démarrage rapide

*(complété au fil des phases)*

```bash
docker compose up -d
python collector/collector.py
```
