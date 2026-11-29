# SahlPay — Plateforme Big Data pour un portefeuille mobile

Projet **Écosystème Big Data 2** (5ème année EMSI, 2026–2027) : suivi des paiements en temps réel et détection de
fraude avec Apache Spark, Kafka, GraphX et GraphFrames.

> **État : Jalon 1 livré** — Parties 1, 2 et 3 (cluster, traitement batch RDD, Spark SQL / DataFrames).
> Les Parties 4 à 6 (streaming, pipeline Kafka de production, graphes) feront l'objet du Jalon 2.

```
producer.py ──► Kafka (topic transactions, 3 partitions) ──► Spark Structured Streaming ──► MinIO (Bronze → Silver → Gold)
     │                                                                                        ▲
     └── --mode file : historique JSON ──► lake/bronze/history/ ──► Spark batch (RDD, SQL) ───┘
```

## Contenu du dépôt

| Chemin | Rôle |
|---|---|
| `docker-compose.yml` | Kafka (KRaft), Spark Master + 2 Workers, MinIO, Jupyter, Spark History Server |
| `docker/spark/Dockerfile` | image commune driver/executors : Spark 3.5.10 + connecteurs S3A, Kafka, Delta + JupyterLab |
| `conf/spark-defaults.conf` | configuration Spark partagée (accès MinIO en S3A, journal d'événements, partitions de shuffle) |
| `conf/log4j2-driver.properties` | journalisation allégée du driver (sorties de notebooks lisibles) |
| `producer.py` | générateur d'événements : `--mode file` (historique) ou `--mode kafka` (flux) |
| `scripts/generate_merchants.py` | génère le référentiel `data/merchants.json` (300 commerçants) |
| `data/` | `merchants.json`, vérité terrain des fraudes injectées (`injected_scenarios.json`) ; l'historique généré n'est pas versionné |
| `notebooks/01_partie1_cluster.ipynb` | Partie 1 : SparkSession sur le cluster, executors, MinIO, topic Kafka |
| `notebooks/02_partie2_rdd.ipynb` | Partie 2 : RDD (`filter`, `reduceByKey`, `aggregateByKey`, `takeOrdered`, lineage, stages) |
| `notebooks/03_partie3_sparksql.ipynb` | Partie 3 : schémas explicites, DataFrame/SQL, jointure, UDF, Parquet Silver, `explain(True)`, comparatif |
| `results/` | mesures et sorties brutes produites par les notebooks (JSON, `explain`, `mc ls`, topic Kafka) |
| `rapport/Rapport_SahlPay_Jalon1_10pages.pdf` | **rapport du Jalon 1 à rendre** (10 pages, limite du sujet) : page de garde EMSI, schémas, tableaux, captures obligatoires |
| `rapport/Rapport_SahlPay_Jalon1_complet.pdf` | version complète (28 pages) : tous les schémas et toutes les captures d'écran |
| `rapport/latex/` | sources LaTeX : `rapport_court.tex` (10 pages), `rapport.tex` (complète), `preambule.tex` et `pagegarde.tex` communs, `generate_tex.py` (tableaux, graphiques et valeurs générés depuis `results/`), logo EMSI |
| `rapport/captures/` | captures d'écran : Spark Master / Worker UI, History Server, JupyterLab, console MinIO, DAG, plan SQL |
| `presentation/` | **présentation PowerPoint** du Jalon 1 (`.pptx`, avec notes de l'orateur) et son export PDF |

## Versions

| Composant | Version |
|---|---|
| Apache Spark | **3.5.10** (Scala 2.12.18, Java 17, Python 3.10) — image `apache/spark:3.5.10-scala2.12-java17-python3-ubuntu` |
| Connecteurs Spark | `hadoop-aws` 3.3.4 + `aws-java-sdk-bundle` 1.12.262 (Hadoop 3.3.4 embarqué), `spark-sql-kafka-0-10_2.12` 3.5.10 + `kafka-clients` 3.4.1, `delta-spark_2.12` 3.2.1 |
| Apache Kafka | **3.9.2**, mode KRaft (image `apache/kafka:3.9.2`) |
| MinIO | `RELEASE.2026-08-04` (image communautaire `pgsty/minio`), client `mc` `RELEASE.2026-11-12` (`pgsty/mc`) |
| Python (image) | JupyterLab 4.6, ipykernel 7.3, pandas 2.2.3, numpy 1.26.4, pyarrow 16.1.0, kafka-python 3.0 |

> L'image officielle `minio/minio` n'est plus distribuée (retirée de Docker Hub et de quay.io fin 2025) :
> `pgsty/minio` est une build communautaire du même serveur MinIO (sa console web s'intitule « Silo »).
> Les images Bitnami (`bitnami/spark`, `bitnami/kafka`) ne sont plus maintenues non plus : on utilise les images Apache officielles.

## Prérequis

- Docker Desktop (Compose v2), **8 Go de RAM** disponibles pour Docker, ~6 Go de disque.
- Python 3.9+ sur l'hôte uniquement pour lancer `producer.py` hors conteneur (bibliothèque standard ; `kafka-python` pour le mode kafka).
- Spark **ne doit pas** être lancé directement sous Windows : tout s'exécute dans les conteneurs (Spark 3.5 ne supporte que Java 8/11/17).

## Lancement

```bash
# 1. Port hôte de l'UI du Spark Master : 8080 par défaut (changer dans .env s'il est déjà occupé)
cp .env.example .env

# 2. Construire l'image Spark commune et démarrer la plateforme (1er build : quelques minutes)
docker compose up -d --build
docker compose ps        # kafka-init et minio-init se terminent (Exited 0) après avoir créé le topic et le bucket
```

| Interface | URL | Identifiants |
|---|---|---|
| Spark Master | http://localhost:8080 (ou le port de `SPARK_MASTER_UI_PORT`) | — |
| Workers | http://localhost:8081, http://localhost:8082 | — |
| JupyterLab | http://localhost:8888 | sans jeton (publié sur 127.0.0.1 uniquement) |
| Spark UI de l'application en cours | http://localhost:4040 | — |
| Spark History Server | http://localhost:18080 | — |
| Console MinIO | http://localhost:9001 | `minioadmin` / `minioadmin` |
| Kafka (depuis l'hôte) | `localhost:9092` (depuis les conteneurs : `kafka:29092`) | — |

### Données (Bronze)

```bash
# Référentiel (déjà versionné ; à régénérer seulement si besoin) et historique de 50 000 événements (graine 42)
python scripts/generate_merchants.py
python producer.py --mode file --n 50000
#   ou, sans Python sur l'hôte : docker compose exec jupyter python producer.py --mode file --n 50000

# Copie dans la couche Bronze du bucket lake
docker compose run --rm mc cp /data/transactions_history.jsonl local/lake/bronze/history/
docker compose run --rm mc cp /data/merchants.json local/lake/bronze/merchants/
```

> Sous Git Bash (Windows), préfixer les commandes contenant des chemins `/...` par `MSYS_NO_PATHCONV=1`.

### Notebooks

Ouvrir JupyterLab (http://localhost:8888) et exécuter dans l'ordre `01` → `02` → `03` (la Partie 3 réutilise les
résultats de la Partie 2). Chaque notebook termine par `spark.stop()` pour libérer les 4 cœurs du cluster. Exécution
sans interface :

```bash
docker compose exec jupyter jupyter nbconvert --to notebook --execute --inplace notebooks/01_partie1_cluster.ipynb
docker compose exec jupyter jupyter nbconvert --to notebook --execute --inplace notebooks/02_partie2_rdd.ipynb
docker compose exec jupyter jupyter nbconvert --to notebook --execute --inplace notebooks/03_partie3_sparksql.ipynb
```

### Preuves demandées

```bash
docker compose run --rm mc ls --recursive local/lake/                                   # couches du data lake
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 \
        --describe --topic transactions                                                 # topic à 3 partitions
```

Les DAG et stages des applications terminées restent consultables dans le History Server (http://localhost:18080).

### Rapport (LaTeX)

Le rapport est écrit en LaTeX (XeLaTeX : polices Fira Sans/Fira Mono, TikZ, tcolorbox, fontawesome5). Les tableaux,
graphiques et chiffres sont générés depuis `results/`, donc toujours cohérents avec les notebooks.

```bash
python rapport/latex/generate_tex.py          # régénère rapport/latex/generated/ depuis results/
cd rapport/latex
tectonic -X compile rapport_court.tex         # version 10 pages (ou : xelatex, deux passes)
tectonic -X compile rapport.tex               # version complète
```

Les informations de la page de garde (binôme, professeur, classe, année) sont des macros en tête de `preambule.tex`.

### Présentation

`presentation/SahlPay_Jalon1_Presentation.pptx` : 11 diapositives (contexte, architecture, Parties 1 à 3, bilan) avec
graphiques PowerPoint natifs et notes de l'orateur pour la soutenance.

### Mode flux (Jalon 2)

```bash
python producer.py --mode kafka --rate 20                     # depuis l'hôte (localhost:9092)
docker compose exec jupyter python producer.py --mode kafka --rate 20   # depuis le conteneur (kafka:29092)
```

## Générateur `producer.py`

Conforme à la description du sujet (§ 2.1) : un événement JSON par changement d'état (`INITIATED`, `AUTHORIZED`,
`COMPLETED`, `REJECTED`, `REVERSED`), types `P2M`/`P2P`, canaux `APP`/`QR`/`USSD`, ≈ 5 % d'événements en retard
(jusqu'à 15 min), ≈ 2 % de doublons (même `tx_id` et même `status`) et des scénarios de fraude injectés (appareils
partagés, transferts circulaires A → B → C → A, comptes collecteurs). Les scénarios injectés sont décrits dans
`data/injected_scenarios.json` (vérité terrain pour la Partie 6). Le tirage est déterministe (`--seed 42`).
Si l'enseignant fournit son propre `producer.py` / `merchants.json`, il suffit de les substituer et de relancer les
étapes ci-dessus.

## Dépannage

- **Port 8080 déjà utilisé** (ex. service Windows PEMHTTPD installé avec PostgreSQL) : `SPARK_MASTER_UI_PORT=8090` dans `.env`.
- **« Initial job has not accepted any resources »** : une autre application occupe les 4 cœurs ; arrêter sa session (`spark.stop()`).
- **Conflit de nom de conteneur** : les conteneurs sont préfixés `sahlpay-` pour ne pas entrer en collision avec d'autres TP.
- Arrêt : `docker compose stop` (données conservées) ou `docker compose down` (conteneurs supprimés, volumes conservés) ;
  `docker compose down -v` efface aussi Kafka, MinIO et les journaux Spark.
