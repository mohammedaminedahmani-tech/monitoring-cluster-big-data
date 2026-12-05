# Monitoring intelligent d'un cluster Big Data

[![CI](https://github.com/mohammedaminedahmani-tech/monitoring-cluster-big-data/actions/workflows/ci.yml/badge.svg)](https://github.com/mohammedaminedahmani-tech/monitoring-cluster-big-data/actions/workflows/ci.yml)
[![E2E et déploiement](https://github.com/mohammedaminedahmani-tech/monitoring-cluster-big-data/actions/workflows/e2e.yml/badge.svg)](https://github.com/mohammedaminedahmani-tech/monitoring-cluster-big-data/actions/workflows/e2e.yml)
![AWS](https://img.shields.io/badge/AWS-EC2-FF9900)
![Python](https://img.shields.io/badge/Python-3.12-blue)
![Hadoop](https://img.shields.io/badge/Hadoop-3.4-66CCFF)
![Spark](https://img.shields.io/badge/Spark%20on%20YARN-3.5.5-orange)
![Kafka](https://img.shields.io/badge/Kafka-7.5-black)
![Grafana](https://img.shields.io/badge/Grafana-11.3-F46800)

Plateforme de supervision **intelligente** d'un cluster **Hadoop + Spark sur YARN** : elle collecte l'état
du cluster toutes les 5 secondes, l'analyse en temps réel avec **Kafka** et **Spark Structured Streaming**,
détecte les pannes par des **règles** et les comportements anormaux par **machine learning**,
**anticipe** les saturations avant qu'elles arrivent, puis **répare elle-même** ce qui peut l'être
(5 types de réparation, avec garde-fous). Tout est conteneurisé, testé de bout en bout et **déployé
automatiquement sur AWS EC2** par une chaîne **CI/CD GitHub Actions**.

> Projet de module Big Data Analytics — ENSA Fès — 3IACN — 2026/2027
> Auteur : Mohammed Amine Dahmani

```
panne → détection (~20 s) → alerte → auto-réparation (~30 s) → résolution (~1 min) — sans intervention humaine
tendance → prévision (« 90 % dans ~8 min ») → nettoyage préventif → la saturation n'arrive jamais
```

---

## 1. Problématique

Un cluster Big Data compte de nombreux services répartis sur plusieurs nœuds : NameNode et DataNodes (HDFS),
ResourceManager et NodeManagers (YARN), applications Spark. Leurs outils natifs réagissent lentement :
HDFS attend environ **10 minutes** avant de déclarer un DataNode mort. Et les seuils fixes classiques
(« CPU > 80 % ») sont les mêmes pour tous les composants : trop tolérants pour les uns, trop sévères pour
les autres.

**Objectif :** surveiller le cluster en continu, détecter vite les pannes **et** les comportements
inhabituels, les présenter dans un tableau de bord unique, et réparer automatiquement les pannes simples.

## 2. Architecture

```
┌──────────────────────────── CLUSTER SURVEILLÉ (profil "cluster") ────────────────────────────┐
│ HDFS  : NameNode + 2 DataNodes                         (stockage, réplication 2)             │
│ YARN  : ResourceManager + 2 NodeManagers               (ressources : 2 × 2 Go, 2 × 2 cœurs)  │
│ Spark : spark-client -> applications Spark SUR YARN    (exécutées par les NodeManagers)      │
│         jobs toutes les 5 min sur des VENTES RÉELLES (Olist) : ingestion d'un mois, rapport  │
└────────────────┬─────────────────────────────────────────────────────────────▲───────────────┘
                 │ docker stats + API JMX/REST (HDFS, YARN, applications Spark)  │ docker start / restart
                 ▼                                                               │
 1. COLLECTE      mon-collector — toutes les 5 s                                 │
                 ▼                                                               │
 2. TRANSPORT     Kafka — topics `metrics` et `alerts` ──────────────────────────┼──┐
                 ▼                                                               │  │
 3. TRAITEMENT    mon-spark-processor (Spark Structured Streaming)               │  │
                  • ingestion des mesures (micro-batch de 10 s)                  │  │
                  • fenêtres glissantes d'1 min (pas de 30 s, watermark 30 s)    │  │
                  • règles d'alerte (avec délais anti-fausses alertes)           │  │
                  • score d'anomalie ML par conteneur (> 1 = anomalie)           │  │
                  • prévisions : tendance (régression linéaire) -> saturation    │  │
                  • cycle de vie des alertes -> publiées dans `alerts` ──────────┼──┘
                 ▼                                                               │
 4. STOCKAGE      PostgreSQL — mesures, fenêtres + score, services, alertes, actions
                 ▼                                                               │
 5. RESTITUTION   Grafana — 26 panneaux "as code", annotations des alertes et réparations
                                                                                 │
 6. AUTO-RÉPARATION  mon-autoreparation — écoute `alerts`, attend 30 s, répare ──┘
 7. ML (hors ligne)  ml-trainer — KMeans (Spark MLlib), modèle rechargé à chaud par le streaming
```

### Données traitées : ventes réelles Olist

Le cluster travaille sur le jeu de données public **Olist** (place de marché brésilienne) : environ
**100 000 commandes réelles anonymisées** (112 650 articles vendus, 2016 – 2018), avec clients, produits,
paiements, livraisons et avis.

| Étape | Job | Résultat dans HDFS |
|---|---|---|
| Chargement (une fois) | `preparer_olist.py` : téléchargement des 8 CSV, zone brute, jointure | `/olist/brut` (CSV, 62 Mo) → `/olist/commandes` (Parquet partitionné par mois, 7 Mo) |
| Ingestion (toutes les 5 min, sur YARN) | `ingestion_ventes.sql` : rejoue **un mois** de ventes (rotation sur 20 mois) | `/data/ventes/lot=N` |
| Rapport (toutes les 5 min, sur YARN) | `rapport_ventes.sql` : par état et par catégorie | `/data/rapports/…` : commandes, chiffre d'affaires, délai de livraison, taux de retard, note client |

> Source : [Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)
> (licence CC BY-NC-SA 4.0), téléchargé depuis une copie GitHub figée sur un commit précis.

## 3. Métriques collectées

| Niveau | Source | Exemples |
|---|---|---|
| Système (par conteneur) | `docker stats` | CPU %, mémoire %, réseau, disque, processus |
| HDFS | NameNode JMX (`:9870/jmx`) | DataNodes vivants/morts, blocs sous-répliqués, capacité utilisée |
| YARN | ResourceManager REST (`/ws/v1/cluster/metrics`) | NodeManagers actifs/perdus, mémoire allouée, applications |
| Applications Spark | ResourceManager REST (`/ws/v1/cluster/apps`) | applications en cours / en attente, conteneurs, mémoire |
| Jobs Spark | ResourceManager REST (applications terminées) | jobs réussis / en échec sur 15 min, durée moyenne et maximale |
| Données du projet | WebHDFS (`GETCONTENTSUMMARY` de `/data`) | volume réel (octets écrits × réplication), part du budget alloué |

## 4. Alertes

Chaque alerte a un **cycle de vie** : ouverte **une seule fois** (`OUVERTE`), puis `RESOLUE`
automatiquement quand la condition disparaît. Elle est publiée sur le topic Kafka `alerts`.

| Type | Exemples | Réaction |
|---|---|---|
| 📏 Pannes | conteneur absent, service injoignable, DataNode / NodeManager manquant | **immédiate** (~20 s) |
| 📏 Surcharges | CPU > 80 % ou mémoire > 85 % sur 1 min, mémoire YARN saturée, blocs sous-répliqués | après un **délai** (1 à 2 min) |
| 📏 Jobs Spark | job en échec, job anormalement long (> 5 min), application bloquée en attente (> 5 min) | immédiate |
| 🤖 Anomalie (ML) | comportement inhabituel **pour ce conteneur**, même sous les seuils fixes | ~30 s – 1 min |
| 🔮 Prévision | saturation des données HDFS prévue (< 60 min), mémoire d'un conteneur prévue à 95 % (< 30 min) | **avant** le problème |

**Délais anti-fausses alertes** (équivalent du `for:` de Prometheus) : une surcharge doit **durer** avant
d'alerter. Exemple : pendant un job, la mémoire YARN est normalement pleine ; on n'alerte que si elle le
reste plus de 2 minutes (jobs bloqués). Les pannes, elles, sont signalées immédiatement.

**Détection d'anomalies :** chaque conteneur est comparé à **son propre profil habituel** (médiane / MAD),
puis un KMeans (k choisi par silhouette) apprend les états normaux du cluster ; le seuil de chaque
conteneur suit la règle de Tukey (Q3 + 3·IQR, minimum 3). Le modèle apprend sur une **fenêtre récente**
(`ENTRAINEMENT_HEURES`, 24 h par défaut) : quand le cluster change (nouvelle version, Spark sur YARN…),
l'ancien comportement ne sert plus de référence.

### 🔮 Anticipation : prévoir la saturation avant qu'elle arrive

Pour l'espace des données HDFS et la mémoire de chaque conteneur, le traitement en continu calcule la
**tendance** sur la dernière heure (régression linéaire) et le temps restant avant le seuil :

```
temps restant = (seuil − valeur actuelle) / pente        -> alerte si < 60 min (HDFS) ou < 30 min (mémoire)
```

Pour éviter les fausses prévisions : au moins **10 min** de mesures, une tendance **montante** et
**régulière** (coefficient **R² ≥ 0,6**). Le volume HDFS est mesuré en octets **réellement écrits** ×
réplication (`length`), et non en espace réservé (`spaceConsumed`) : pendant une écriture, HDFS réserve
un bloc complet de 128 Mo par fichier, ce qui créait de faux pics.

## 5. Auto-réparation

Le service `mon-autoreparation` écoute les alertes (topic `alerts`) et agit seul. **5 types de réparation** :

| # | Alerte | Action automatique | Nature |
|---|---|---|---|
| 1 | `conteneur_absent` (DataNode, NodeManager, NameNode…) | `docker start` du conteneur | corrective |
| 2 | `service_injoignable` (HDFS, YARN) | `docker restart` du NameNode / ResourceManager | corrective |
| 3 | `jobs_en_echec` (dernier job Spark échoué) | relance du cycle de jobs (`cycle.sh`) | corrective |
| 4 | `application_bloquee` (en attente de ressources > 5 min) | arrêt de l'application via l'API REST de YARN | corrective |
| 5 | `hdfs_saturation_prevue` (🔮 prévision) | suppression des plus anciens lots (garde les 6 plus récents) | **préventive** |

Les surcharges et anomalies ML ne sont **pas** réparées automatiquement : leur cause peut être un vrai
travail en cours, qu'il ne faut pas interrompre à l'aveugle. Elles restent pour un humain.

**Garde-fous :**
- attente de **30 s** avant d'agir : si l'alerte se résout seule, la réparation est **annulée** (tracé) ;
- au maximum **3 tentatives par heure** et par conteneur, puis abandon tracé (« intervention humaine requise ») ;
- **une réparation ne doit pas en casser une autre** : le nettoyage HDFS attend la fin des jobs Spark en
  cours (vérifié auprès de YARN), au plus 5 min, car la saturation reste prioritaire ;
- seuls les conteneurs du cluster sont réparables ; interrupteur `AUTOREPARATION_ACTIVE`.

Chaque action est enregistrée (table `actions_reparation`) et affichée dans Grafana (tableau et annotations).

## 6. Stack technique

| Domaine | Outils |
|---|---|
| Big Data | Hadoop 3.4 (HDFS, YARN), Spark 3.5.5 sur YARN (Structured Streaming, Spark SQL, MLlib), Kafka (Confluent 7.5) |
| Stockage | PostgreSQL 16, HDFS (Parquet) |
| Visualisation | Grafana 11.3 (datasources et dashboards provisionnés) |
| DevOps | Docker, Docker Compose (healthchecks, profils, limites mémoire), Git/GitHub, pytest, flake8 |
| CI/CD et cloud | GitHub Actions (CI, test E2E, publication, déploiement), GitHub Container Registry, AWS EC2, IAM |

## 7. Démarrage rapide (en local)

**Prérequis :** Docker Desktop (environ 6 à 8 Go de mémoire libres).

```bash
cp .env.example .env                        # puis changer les mots de passe
docker compose --profile cluster up -d      # plateforme + cluster Hadoop / YARN / Spark
```

Après quelques heures de collecte, entraîner le modèle de détection d'anomalies :

```bash
docker compose --profile ml run --rm ml-trainer                           # 24 dernières heures
docker compose --profile ml run --rm -e ENTRAINEMENT_HEURES=10 ml-trainer # fenêtre plus courte
docker compose restart spark-processor                                    # recharge le modèle
```

| Interface | Adresse |
|---|---|
| Grafana (dashboard « Monitoring du cluster Big Data ») | http://localhost:3000 |
| HDFS (NameNode) / YARN (ResourceManager) | http://localhost:9870 · http://localhost:8088 |
| Spark UI du streaming | http://localhost:4041 |

Rejouer les scénarios de démonstration :

```bash
docker stop datanode2                       # panne : alerte en ~20 s, réparée seule en ~1 min
docker exec -d datanode1 timeout 180 sh -c "while true; do :; done"   # surcharge CPU de 3 min
yarn application -kill <id du job rapport-ventes>   # (dans resourcemanager) job en échec -> relancé seul
docker exec spark-client sh -c '/opt/spark/bin/spark-submit \
  --class org.apache.spark.examples.SparkPi /opt/spark/examples/jars/spark-examples_*.jar 200'   # calcul sur YARN
```

Démo de la **prévision** : mettre `BUDGET_DONNEES_MO=300` dans `.env`, `docker compose up -d collector`,
puis simuler un pic de charge (le mois du Black Friday 2017, copié 30 fois par lot, ≈ +6 % par lot) :

```powershell
for ($i=1; $i -le 20; $i++) { docker exec spark-client /opt/spark/bin/spark-sql --hivevar lot=demo$i `
  --hivevar mois=2017-11 --hivevar copies=30 -f /opt/jobs/ingestion_ventes.sql 2>$null | Out-Null }
# ~10 min : alerte 🔮 à ~70 % -> nettoyage préventif -> la courbe chute avant 90 %
```

## 8. Tests, CI/CD et déploiement sur AWS

```
git push ─┬─> CI : flake8 + 60 tests pytest + validation Docker + construction des 3 images
          └─> E2E : plateforme + cluster démarrés sur une VM GitHub
                    • calcul SparkPi sur YARN, jobs réguliers réussis
                    • panne de datanode2 -> alerte CRITIQUE -> AUTO-RÉPARATION -> résolution
                 └─> publication des images sur GHCR (si le test E2E réussit)
                      └─> déploiement automatique sur l'instance AWS EC2
```

| Workflow | Rôle |
|---|---|
| [`ci.yml`](.github/workflows/ci.yml) | qualité (flake8), tests unitaires (pytest), validation Compose, construction des images |
| [`e2e.yml`](.github/workflows/e2e.yml) | test de bout en bout ([`scripts/test_e2e.sh`](scripts/test_e2e.sh)), publication, déploiement |
| [`deploy.yml`](.github/workflows/deploy.yml) | déploiement sur EC2 : `git pull`, `compose pull`, `up -d`, rechargement, vérification de santé |
| [`serveur.yml`](.github/workflows/serveur.yml) | bouton **Run workflow** : `demarrer` / `arreter` / `etat` (+ mise à jour de l'IP autorisée) ; **arrêt automatique chaque nuit** |

**Infrastructure AWS :** une instance EC2 `m7i-flex.large` (Ubuntu 24.04, 8 Go + 4 Go de swap),
démarrée seulement pendant les sessions de travail (arrêt automatique la nuit : maîtrise des coûts).
Au démarrage, le résumé du workflow donne un **lien direct vers Grafana** (`http://<IP>`).

**Sécurité :**
- Grafana (port 80) et SSH (port 22) ouverts **uniquement pour l'IP de l'utilisateur**, mise à jour par
  le workflow `serveur.yml` ;
- GitHub agit sur AWS avec un utilisateur IAM **dédié**, limité aux ressources étiquetées `Projet=monitoring` ;
- pendant un déploiement, le port 22 est ouvert **seulement pour l'IP de la VM GitHub**, puis refermé ;
- clé SSH de déploiement distincte, identité du serveur vérifiée (`EC2_HOST_KEY`), secrets dans les
  *GitHub Secrets*, mots de passe du serveur dans un `.env` non versionné.

Tests en local :

```bash
pip install -r requirements-dev.txt
python -m pytest -v      # 60 tests : collecte, règles, délais, prévisions, ML, alertes, auto-réparation
python -m flake8
bash scripts/test_e2e.sh # test de bout en bout (Linux / Git Bash)
```

## 9. Structure du dépôt

```
Projet-Monitoring/
├── docker-compose.yml        # plateforme + profils "cluster" (Hadoop/YARN/Spark) et "ml" (entraînement)
├── .env.example              # configuration (ports, mots de passe, seuils, auto-réparation)
├── collector/                # collecte docker stats + API HDFS/YARN/Spark -> Kafka (+ Dockerfile)
├── processing/               # Spark Structured Streaming, règles, alertes, score ML (+ Dockerfile)
├── autoreparation/           # service d'auto-réparation (+ Dockerfile)
├── ml/                       # entraînement KMeans et détecteur d'anomalies
├── cluster/hadoop/           # configuration HDFS / YARN (ressources, ordonnanceur)
├── cluster/spark/            # configuration de Spark sur YARN et jobs réguliers (Spark SQL)
├── sql/                      # schéma PostgreSQL (init.sql) et migrations
├── grafana/                  # datasource et dashboard provisionnés
├── scripts/test_e2e.sh       # test de bout en bout
├── tests/                    # tests unitaires (pytest)
└── .github/workflows/        # CI, E2E + publication + déploiement, pilotage du serveur
```

## 10. Feuille de route

| Phase | Contenu | État |
|---|---|---|
| 0 – 5 | Cadrage, infrastructure Docker, collecteur, Spark Streaming, règles et alertes, Grafana | ✅ |
| 6 | Détection d'anomalies (KMeans, seuils par conteneur) | ✅ |
| 7 | DevOps : tests, flake8, CI GitHub Actions, collecteur conteneurisé | ✅ |
| 8 | Cluster intégré, test E2E, images GHCR, déploiement continu sur AWS EC2 | ✅ |
| 9 | Spark sur YARN (2 NodeManagers), jobs Spark réguliers sur HDFS, suivi des jobs | ✅ |
| 10 | Délais anti-fausses alertes et **auto-réparation** (2 types) | ✅ |
| 11 | **5 réparations**, **prévisions** (HDFS, mémoire), garde-fous, ML sur fenêtre récente | ✅ |
| 12 | Rapport et soutenance | 🔄 |

**Scénarios validés (et rejoués à chaque push par le test E2E) :** arrêt d'un DataNode → alerte CRITIQUE
en ~20 s (contre ~10 min pour HDFS) → redémarrage automatique en ~30 s → alerte résolue en ~1 min,
sans intervention humaine. Job Spark tué → alerte → **relance automatique** en 30 s. Remplissage de
HDFS → **prévision** de saturation à ~70 % → **nettoyage préventif** → la saturation n'arrive pas.
Surcharge CPU d'un DataNode → anomalie ML puis règle de seuil, résolues après la fin de la charge.

## 11. Améliorations possibles

- Réentraînement **automatique chaque nuit** (workflow planifié), pour suivre les nouvelles versions
  déployées et la dérive des données (*data drift*).
- Détection d'anomalies sur la **durée des jobs** Spark (ML) ; modèles de prévision saisonniers.
- **Mise à l'échelle automatique** des NodeManagers selon la charge, avec **Kubernetes** (k3s).
- Authentification GitHub → AWS par **OIDC** (rôle IAM temporaire) et HTTPS avec nom de domaine.
- Infrastructure décrite en code (**Terraform**).
