# SahlPay — Plateforme Big Data d'analyse des transactions mobiles

## 1. Présentation du projet

SahlPay est un projet académique Big Data portant sur le traitement
batch et streaming des transactions financières mobiles, la construction
d'un Data Lake et la détection de comportements suspects par analyse de graphes.

### Équipe

- Meryem EL HERHARI
- Oumaima Mendil
- EMSI Rabat — 5e année Génie Informatique
- Option : Développement Digital et Systèmes d'Information
- Année universitaire : 2026-2027

## 2. Périmètre fonctionnel

| Partie | Fonctionnalité | Technologies |
|---|---|---|
| 1 | Configuration du cluster distribué | Docker, Spark Standalone |
| 2 | Traitement batch distribué | Spark RDD |
| 3 | Analyse et optimisation | DataFrames, Spark SQL |
| 4 | Ingestion temps réel | Kafka, Structured Streaming |
| 5 | Nettoyage, enrichissement et KPI | Parquet, Delta Lake |
| 6 | Analyse de graphes et anomalies | GraphFrames, GraphX |

## 3. Architecture

```mermaid
flowchart TD
    H[Historique JSONL] --> B[Batch Spark RDD et SQL]
    P[Producteur de transactions] --> K[Apache Kafka]
    K --> R[Bronze - JSON brut]
    K --> S[Silver - Parquet]
    M[Referentiel commercants] --> S
    S --> G[Gold - KPI Delta Lake]
    S --> GP[Construction du graphe]
    GP --> GF[GraphFrames - Python]
    GP --> GX[GraphX - Scala]
    GF --> A[Gold - Graph Analysis]
    GX --> C[Comparaison des degres]
    GF --> C
    A --> V[Visualisations et dashboard]
```

Bronze et Silver consomment directement Kafka avec des checkpoints
indépendants. Gold exploite les données Silver.

## 4. Environnement technique

| Technologie | Version |
|---|---|
| Apache Spark / PySpark | 3.5.3 |
| Python | 3.8.10 |
| Scala | 2.12.18 |
| Java | 11.0.24 |
| Apache Kafka | 3.7.0 - KRaft |
| Delta Lake | 3.2.0 |
| GraphFrames Python | 0.6 |
| GraphFrames JVM | 0.10.1 - Spark 3 / Scala 2.12 |
| GraphX | 3.5.3 |
| Hadoop AWS | 3.3.4 |
| AWS Java SDK | 1.12.262 |
| JupyterLab | 4.2.5 |
| Faker | 35.2.2 |
| NetworkX | 3.1 |
| Matplotlib | 3.7.5 |
| NumPy | 1.24.4 |
| Kafka Python | 2.0.2 |
| Stockage S3 compatible | Silo / pgsty |
| Conteneurisation | Docker et Docker Compose |

La compatibilité du wrapper Python GraphFrames 0.6 avec le JAR
0.10.1 a été vérifiée pour les opérations utilisées dans ce projet.

## 5. Prérequis

- Git
- Docker Desktop avec Docker Compose
- Connexion Internet pour les images et dépendances Maven
- Ressources suffisantes pour deux workers Spark de 2 Go chacun

Les commandes suivantes sont adaptées à Windows PowerShell.

## 6. Installation et lancement

```powershell
git clone https://github.com/elherhari/sahlpay-bigdata-jalon1.git
cd sahlpay-bigdata-jalon1
docker compose up -d --build
docker compose ps -a
```

Le bucket lake et le topic transactions à trois partitions sont
créés automatiquement par les services d'initialisation.

### Interfaces

| Service | Adresse |
|---|---|
| Spark Master | http://localhost:8080 |
| Spark Worker 1 | http://localhost:8081 |
| Spark Worker 2 | http://localhost:8082 |
| Spark Application UI | http://localhost:4040 |
| JupyterLab | http://localhost:8888 |
| Console de stockage | http://localhost:9001 |
| API S3 | http://localhost:9000 |
| Kafka externe | localhost:9092 |
| Kafka interne | kafka:19092 |

Identifiants locaux du stockage : minioadmin / minioadmin.

Cette configuration est réservée à un environnement pédagogique local.
Elle ne doit pas être exposée publiquement sans sécurisation.

## 7. Génération des données historiques

En l'absence des fichiers initiaux du sujet, un générateur de données
synthétiques a été utilisé.

```powershell
docker compose exec -T jupyter python3 scripts/generate_test_data.py
```

Le script génère :

- transactions_history.jsonl : 50 000 événements historiques ;
- merchants.json : 300 commerçants ;
- huit villes marocaines ;
- environ 2 % de doublons.

Ces fichiers générés ne sont pas versionnés dans Git.

### Import dans le Data Lake

```powershell
docker run --rm --network sahlpay-bigdata-jalon1_default -v "${PWD}:/work" --entrypoint /bin/sh pgsty/mc:RELEASE.2026-11-12T00-00-00Z -c "mc alias set local http://minio:9000 minioadmin minioadmin && mc cp /work/transactions_history.jsonl local/lake/bronze/history/ && mc cp /work/merchants.json local/lake/bronze/ref/"
```

Adapter le nom du réseau Docker si le dossier du projet porte
un autre nom. Utiliser docker network ls pour le vérifier.

## 8. Jalon 1 — Traitements batch

### Partie 1 : cluster Spark

```powershell
docker compose exec -T jupyter python3 scripts/part1_cluster.py
```

Le cluster comporte deux workers, quatre coeurs et 4 Go de mémoire
worker au total.

### Partie 2 : RDD

```powershell
docker compose exec jupyter python3 scripts/part2_rdd.py
```

Calcul du montant total et du montant moyen encaissé par ville
avec les transformations et actions RDD.

### Partie 3 : DataFrames et Spark SQL

```powershell
docker compose exec jupyter python3 scripts/part3_dataframe.py
```

- Agrégations par ville et catégorie.
- Jointure avec le référentiel commerçants.
- Comparaison DataFrame API et Spark SQL.
- Comparaison UDF Python et expressions natives.
- Analyse des plans d'exécution.
- Export Parquet.

## 9. Jalon 2 — Structured Streaming

### Partie 4 : producteur Kafka

Dans un premier terminal :

```powershell
docker compose exec jupyter python3 -u producer_test.py --mode kafka --rate 20 --duration 420 --time-factor 10
```

Le producteur simule des événements de transactions, des doublons,
des retards et des scénarios suspects injectés.

Dans un deuxième terminal :

```powershell
docker compose exec jupyter python3 -u scripts/part4_streaming.py 480
```

Quatre requêtes streaming sont exécutées :

- affichage console en mode append ;
- ingestion Bronze JSON en mode append ;
- agrégation ville/statut en mode complete ;
- agrégation temporelle avec watermark en mode update.

Appuyer sur Entrée lorsque le script demande de fermer l'application.

### Test des événements tardifs

```powershell
docker compose exec -T jupyter python3 scripts/test_watermark.py
```

Ce test contrôlé utilise une source JSON locale pour vérifier
le rejet d'un événement tardif par le watermark.

## 10. Partie 5 — Pipeline Silver et Gold

### Initialisation de Silver

Après la production des événements Kafka, exécuter :

```powershell
docker compose exec -T -e PIPELINE_MODE=silver_only jupyter python3 -u scripts/part5_pipeline.py
```

Cette étape initialise les fichiers Parquet et leur schéma avant
le premier lancement des requêtes Gold.

### Exécution du pipeline complet

```powershell
docker compose exec jupyter python3 -u scripts/part5_pipeline.py 240
```

Silver applique :

- validation des clés et des timestamps ;
- watermark de dix minutes ;
- dédoublonnage sur tx_id et status ;
- jointure stream-static avec les commerçants ;
- classification des montants ;
- partitionnement Parquet par ville et date.

Classification des montants :

| Catégorie | Montant MAD |
|---|---|
| micro | inférieur à 50 |
| standard | de 50 à 2 000 inclus |
| eleve | supérieur à 2 000 |

### KPI Gold

| KPI | Fenêtre | Indicateurs |
|---|---|---|
| kpi_city_10min | Tumbling 10 min | Nombre et montant des événements COMPLETED |
| kpi_reject_rate_sliding | Sliding 10 min / 5 min | Taux de rejet par ville |
| kpi_sessions_device | Session 5 min | Nombre d'événements et durée par appareil |

Les KPI sont stockés en Delta Lake.

Le nombre d'événements d'une session ne représente pas nécessairement
un nombre de transactions métier distinctes. La durée correspond
à l'écart entre le premier et le dernier événement.

Les fenêtres encore ouvertes ne sont pas exportées en mode append
tant que le watermark ne permet pas leur finalisation.

### Test de reprise

Arrêter normalement le pipeline, produire de nouveaux événements,
puis relancer le même script sans supprimer les checkpoints.

```powershell
docker compose exec jupyter python3 -u producer_test.py --mode kafka --rate 20 --duration 120
docker compose exec jupyter python3 -u scripts/part5_pipeline.py 240
docker compose exec -T jupyter python3 scripts/verify_resume.py
docker compose exec -T jupyter python3 scripts/gold_check.py
```

Le script verify_resume.py compare les clés métier valides de Kafka
et de Silver afin de vérifier les pertes et les doublons.

## 11. Partie 6 — Analyse de graphes

### Vérification de GraphFrames

```powershell
docker compose exec -T jupyter python3 scripts/test_graphframes.py
```

### Construction du graphe

```powershell
docker compose exec -T jupyter python3 scripts/verify_graph_source.py
docker compose exec -T jupyter python3 scripts/part6_prepare.py
```

Le graphe est construit à partir des événements COMPLETED de Silver.

Types de sommets :

- wallet : compte mobile ;
- merchant : commerçant ;
- device : appareil.

Types d'arêtes :

- USES_DEVICE ;
- PAYS ;
- TRANSFERS_TO.

Les arêtes sont agrégées avec le nombre de transactions et le
montant total en MAD.

### Analyse GraphFrames

```powershell
docker compose exec -T jupyter python3 scripts/part6_graphframes.py
```

Détection des motifs, calcul des degrés et des composantes connexes.

### Analyse GraphX

```powershell
docker compose exec -T jupyter bash graphx/run_graphx.sh
```

Calcul des degrés, des composantes connexes et du PageRank
sur le sous-graphe des transferts P2P.

### Comparaison GraphFrames / GraphX

```powershell
docker compose exec -T jupyter python3 scripts/part6_compare.py
```

### Visualisations

```powershell
docker compose exec -T jupyter python3 scripts/part6_visualize.py
```

Les figures sont enregistrées dans report/figures/.

## 12. Règles de détection

| Signalement | Critère |
|---|---|
| Appareil partagé | Au moins 5 comptes distincts |
| Transfert circulaire | Cycle orienté de 3 comptes distincts |
| Compte collecteur | Au moins 10 expéditeurs et montant moyen inférieur ou égal à 100 MAD |
| Grande composante | Composante de 8 à 100 sommets |

Ces règles identifient des comportements suspects et ne constituent
pas une preuve définitive de fraude.

## 13. Résultats expérimentaux validés

Les valeurs suivantes correspondent au jeu de données utilisé
lors des tests finaux du projet.

### Streaming et Data Lake

| Indicateur | Résultat |
|---|---:|
| Événements Kafka | 11 187 |
| Événements Bronze | 11 187 |
| Offsets Bronze dupliqués | 0 |
| Doublons métier éliminés | 209 |
| Événements Silver | 10 978 |
| Clés Silver manquantes | 0 |
| Doublons Silver | 0 |
| KPI Tumbling | 90 |
| KPI Sliding | 188 |
| KPI Sessions | 3 354 |
| Total des lignes KPI Gold | 3 632 |

### Analyse de graphes

| Indicateur | Résultat |
|---|---:|
| Sommets du graphe global | 4 591 |
| Arêtes du graphe global | 4 761 |
| Comptes mobiles | 1 934 |
| Appareils | 2 357 |
| Commerçants | 300 |
| Sommets du sous-graphe P2P | 1 033 |
| Arêtes du sous-graphe P2P | 633 |
| Concordance des degrés GF/GX | 100 % |
| Composantes connexes P2P | 402 |
| Signalements | 9 |
| Scénarios injectés retrouvés | 3/3 |

### Comparaison des performances

| Moteur | Temps de calcul des degrés |
|---|---:|
| GraphFrames | 1,06 s |
| GraphX | 0,59 s |

Ces mesures correspondent à une exécution expérimentale.
Elles ne constituent pas un benchmark généralisable.

### Anomalies injectées retrouvées

- D-FRAUD-001 : appareil partagé par 12 comptes.
- W-CYC-A > W-CYC-B > W-CYC-C : transfert circulaire.
- W-COLL-001 : compte collecteur recevant des transferts de 25 comptes.

Les trois scénarios injectés ont été retrouvés. Six grandes
composantes supplémentaires ont également été signalées.
Ces dernières ne sont pas des fraudes confirmées.

## 14. Visualisations

### Graphe des comportements suspects

![Graphe des comportements suspects](report/figures/graph_suspects.png)

### Tableau de bord des anomalies

![Dashboard des anomalies](report/figures/dashboard_anomalies.png)

### Scénarios individuels

- [Appareil partagé](report/figures/shared_device.png)
- [Transfert circulaire](report/figures/circular_transfer.png)
- [Compte collecteur](report/figures/collector_account.png)

## 15. Organisation du Data Lake

```text
lake/
├── bronze/
│   ├── history/
│   ├── ref/
│   └── transactions_raw/
├── silver/
│   └── transactions_clean/
├── gold/
│   ├── kpi_city_10min/
│   ├── kpi_reject_rate_sliding/
│   ├── kpi_sessions_device/
│   └── graph_analysis/
├── graph/
│   ├── vertices/
│   ├── edges/
│   ├── gf_degrees/
│   ├── graphx_degrees/
│   └── graphx_pagerank/
└── checkpoints/
```

## 16. Organisation du dépôt

```text
sahlpay/
├── docker-compose.yml
├── Dockerfile
├── .gitignore
├── .gitattributes
├── producer_test.py
├── ground_truth.json
├── README.md
├── graphx/
│   ├── graphx_analysis.scala
│   └── run_graphx.sh
├── scripts/
│   ├── common.py
│   ├── generate_test_data.py
│   ├── part1_cluster.py
│   ├── part2_rdd.py
│   ├── part3_dataframe.py
│   ├── part4_streaming.py
│   ├── part5_pipeline.py
│   ├── part6_prepare.py
│   ├── part6_graphframes.py
│   ├── part6_compare.py
│   ├── part6_visualize.py
│   ├── gold_check.py
│   ├── test_watermark.py
│   ├── test_graphframes.py
│   └── verify_*.py
└── report/
    └── figures/
```

## 17. Tests et limites de reproductibilité

La reconstruction du Dockerfile et les imports des dépendances
Python ont été validés.

Les scripts suivants ont été utilisés pour les contrôles finaux :

- verify_resume.py
- verify_gold.py
- verify_graph_source.py
- verify_graph.py
- verify_anomalies.py
- verify_graph_exports.py

Certains scripts de validation, assertions GraphX et visualisations
contiennent des valeurs attendues propres au jeu de données expérimental.
Ces valeurs doivent être adaptées lors d'une nouvelle génération.

Le watermark utilisé par verify_gold.py est celui du test final :
2026-12-18 11:30:15 UTC.

La reprise Exactly-once a été validée sur le scénario testé,
par comparaison des clés métier et des offsets. Ce résultat ne
constitue pas une garantie universelle pour toutes les pannes.

Le dédoublonnage sur tx_id et status ne permet pas de purger
automatiquement tout son état avec le watermark actuel.

La détection des trois scénarios injectés ne permet pas d'estimer
la précision du système sur des fraudes réelles.

La reconstruction de l'image est validée, mais un redéploiement
intégral depuis un environnement vierge reste à confirmer.

## 18. Arrêt de l'environnement

```powershell
docker compose stop
```

Ne pas supprimer les volumes, les checkpoints ou les données Kafka
si une reprise du traitement est nécessaire.

## 19. Conclusion

Le projet SahlPay met en oeuvre une chaîne Big Data complète,
du traitement distribué batch à l'analyse streaming et à la
détection de comportements suspects par graphes.

Les six parties ont été développées et validées sur les données
expérimentales du projet.
