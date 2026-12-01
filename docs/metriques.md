# Métriques surveillées

Ce document recense les sources de métriques du cluster cible et les valeurs relevées
lors de la vérification initiale (phase 1, cluster au repos).

## 1. Cluster cible

| Service | Conteneur(s) | Port publié | API de métriques |
|---|---|---|---|
| HDFS NameNode | `namenode` | 9870 | `/jmx` (JMX en JSON) |
| HDFS DataNodes | `datanode1`, `datanode2` | — | via le NameNode |
| YARN ResourceManager | `resourcemanager` | 8088 | `/ws/v1/cluster/metrics` (REST) |
| YARN NodeManager | `nodemanager` | — | via le ResourceManager |
| Spark Master | `spark-master` | 8080 | `/json` |
| Spark Worker | `tp-spark-spark-worker-1` | — | via le Master |
| Système (tous) | tous les conteneurs | — | `docker stats` |

## 2. HDFS — `http://localhost:9870/jmx?qry=Hadoop:service=NameNode,name=FSNamesystemState`

| Métrique | Signification | Valeur relevée | Règle d'alerte envisagée |
|---|---|---|---|
| `NumLiveDataNodes` | DataNodes vivants | 2 | < 2 → critique |
| `NumDeadDataNodes` | DataNodes morts | 0 | > 0 → critique |
| `CapacityTotal` | capacité totale (octets) | 2 162 202 353 664 | — |
| `CapacityUsed` | espace utilisé par HDFS (octets) | 802 816 | — |
| `CapacityRemaining` | espace restant (octets) | 1 993 036 439 552 | < 10 % du total → avertissement |
| `FilesTotal` | nombre de fichiers | 19 | — |
| `BlocksTotal` | nombre de blocs | 5 | — |
| `UnderReplicatedBlocks` | blocs sous-répliqués | 0 | > 0 → avertissement |

## 3. YARN — `http://localhost:8088/ws/v1/cluster/metrics`

| Métrique | Signification | Valeur relevée | Règle d'alerte envisagée |
|---|---|---|---|
| `activeNodes` | NodeManagers actifs | 1 | < 1 → critique |
| `lostNodes` | NodeManagers perdus | 0 | > 0 → critique |
| `unhealthyNodes` | NodeManagers en mauvaise santé | 0 | > 0 → avertissement |
| `appsRunning` | applications en cours | 0 | — |
| `appsFailed` | applications échouées | 0 | augmentation → avertissement |
| `appsCompleted` | applications terminées | 0 | — |
| `allocatedMB` | mémoire allouée (Mo) | 0 | > 90 % de `totalMB` → avertissement |
| `availableMB` | mémoire disponible (Mo) | 8 192 | — |
| `totalMB` | mémoire totale (Mo) | 8 192 | — |

## 4. Spark — `http://localhost:8080/json`

| Métrique | Signification | Valeur relevée | Règle d'alerte envisagée |
|---|---|---|---|
| `status` | état du Master | ALIVE | ≠ ALIVE → critique |
| `aliveworkers` | workers vivants | 1 | < 1 → critique |
| `cores` / `coresused` | cœurs totaux / utilisés | 2 / 0 | — |
| `memory` / `memoryused` | mémoire totale / utilisée (Mo) | 1 024 / 0 | — |

## 5. Système — `docker stats`

| Métrique | Signification | Valeurs relevées (repos) | Règle d'alerte envisagée |
|---|---|---|---|
| `CPUPerc` | CPU utilisé par le conteneur | 0,2 % à 1,9 % | > 80 % pendant 1 min → avertissement |
| `MemUsage` | mémoire utilisée | 215 à 350 Mio par conteneur | > 85 % de la limite → avertissement |
| `NetIO`, `BlockIO` | réseau et disque | — | — |
| `PIDs` | nombre de processus | — | — |

Mémoire totale utilisée par le cluster cible au repos : environ 1,9 Go sur 7,6 Gio.

> Les règles ci-dessus sont des seuils de départ (phase 4). La phase 6 les complétera par une
> détection d'anomalies apprise sur l'historique (comportement « normal » du cluster).
