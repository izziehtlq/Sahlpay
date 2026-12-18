# SahlPay — Plateforme Big Data pour un portefeuille mobile

Projet **Écosystème Big Data 2** (5ème année EMSI, 2026–2027) : suivi des paiements en temps réel et détection de
fraude avec Apache Spark, Kafka, GraphX et GraphFrames.

> **État : projet complet.** Jalon 1 — Parties 1 à 3 (cluster, traitement batch RDD, Spark SQL / DataFrames) ;
> Jalon 2 — Parties 4 à 6 (Structured Streaming, pipeline Spark–Kafka de production, analyse de graphes).
> **Rapport final à rendre : [`rapport/Rapport_SahlPay_Final_10pages.pdf`](rapport/Rapport_SahlPay_Final_10pages.pdf)**
> (10 pages, les six parties, toutes les preuves demandées).

```
producer.py ──► Kafka (topic transactions, 3 partitions) ──► Spark Structured Streaming (5 requêtes)
     │                                                                │
     │                                             MinIO, bucket lake : Bronze ──► Silver ──► Gold (Delta) ──► tableau de bord
     │                                                                  ▲            │           ▲
     └── --mode file : historique JSON ──► Spark batch (RDD, Spark SQL) ┘            └─ GraphFrames · GraphX ─┘ (cas suspects)
```

Résultats de l'exécution finale (18 décembre 2026) : 87 385 messages Kafka traités par cinq requêtes, aucune perte et
aucun doublon après un arrêt réel du pipeline (reprise aux offsets du checkpoint), 8 scénarios de fraude injectés sur 8
retrouvés par l'analyse de graphes, degrés identiques entre GraphX et GraphFrames sur 4 962 comptes.

> Les chiffres du rapport, des notebooks et de `results/` décrivent l'état contrôlé à 14:11 UTC (topic vidé, pipeline
> arrêté). Le générateur et le pipeline ont ensuite été relancés cinq minutes pour les captures d'écran (Spark Master,
> onglet *Structured Streaming*, tableau de bord) : le journal `results/streaming/partie5_progress.jsonl` contient donc
> quelques micro-batches de plus, soit 3 618 messages supplémentaires.

## Contenu du dépôt

| Chemin | Rôle |
|---|---|
| `docker-compose.yml` | Kafka (KRaft), Spark Master + 2 Workers, MinIO, Jupyter, History Server, tableau de bord ; profil `stream` : générateur et pipeline |
| `docker/spark/Dockerfile` | image commune driver/executors : Spark 3.5.10 + connecteurs S3A, Kafka, Delta, GraphFrames + JupyterLab |
| `conf/spark-defaults.conf` | configuration Spark partagée (accès MinIO en S3A, extensions Delta, journal d'événements, partitions de shuffle) |
| `conf/log4j2-driver.properties` | journalisation allégée du driver (sorties de notebooks lisibles) |
| `producer.py` | générateur d'événements : `--mode file` (historique) ou `--mode kafka` (flux continu) |
| `scripts/generate_merchants.py` | génère le référentiel `data/merchants.json` (300 commerçants) |
| `data/` | `merchants.json`, vérité terrain de l'historique (`injected_scenarios.json`) ; l'historique et la vérité terrain du flux ne sont pas versionnés |
| `notebooks/01_partie1_cluster.ipynb` | Partie 1 : SparkSession sur le cluster, executors, MinIO, topic Kafka |
| `notebooks/02_partie2_rdd.ipynb` | Partie 2 : RDD (`filter`, `reduceByKey`, `aggregateByKey`, `takeOrdered`, lineage, stages) |
| `notebooks/03_partie3_sparksql.ipynb` | Partie 3 : schémas explicites, DataFrame/SQL, jointure, UDF, Parquet Silver, `explain(True)`, comparatif |
| `streaming/commun.py` | code partagé du flux : session, schéma, lecture Kafka, nettoyage, écriture Bronze, journal de progression |
| `streaming/partie4_streaming.py` | **Partie 4** : `readStream` Kafka, sink console (`append`, `complete`, `update` + watermark), Bronze JSON |
| `streaming/partie5_pipeline.py` | **Partie 5** : pipeline de production, cinq requêtes avec checkpoint (Bronze, Silver, trois tables Gold Delta) |
| `streaming/controle_reprise.py` | contrôle batch : offsets Kafka, checkpoints et contenu du lake comparés (pertes, doublons) |
| `scripts/demo_reprise.sh` | démonstration arrêt / reprise du pipeline, avec `kafka-consumer-groups.sh --describe` |
| `notebooks/04_partie4_streaming.ipynb` | analyse de la Partie 4 : micro-batches du sink console, couche Bronze, watermark vérifié par recalcul |
| `notebooks/05_partie5_pipeline.ipynb` | analyse de la Partie 5 : Silver, Gold Delta (`DESCRIBE HISTORY`), cohérence, reprise, latence |
| `notebooks/06_partie6_graphes.ipynb` | **Partie 6** : graphe, motifs GraphFrames, lancement et comparaison GraphX, seuils, faux positifs, export |
| `notebooks/src/` | sources des notebooks 04 à 06 au format « percent » (convertis par `scripts/py_vers_notebook.py`) |
| `graphx/AnalyseGraphX.scala` | **GraphX (Scala)** : `Graph(sommets, arêtes)`, `degrees`, `connectedComponents`, `pageRank` |
| `dashboard/` | tableau de bord conformité : `serveur.py` (bibliothèque standard + pyarrow, sans Spark) et `index.html` |
| `results/` | mesures et sorties brutes : journaux du sink console, de la reprise et de GraphX, `explain`, `mc ls`, `DESCRIBE HISTORY`, bilans JSON |
| `rapport/Rapport_SahlPay_Final_10pages.pdf` | **rapport final à rendre** (Parties 1 à 6, 10 pages) |
| `rapport/Rapport_SahlPay_Jalon1_10pages.pdf`, `…_complet.pdf` | rapports du Jalon 1 (version 10 pages et version complète de 28 pages) |
| `rapport/latex/` | sources LaTeX : `rapport_final.tex`, `rapport_court.tex`, `rapport.tex`, `preambule_final.tex` et `pagegarde_final.tex` (style du rapport final), `preambule.tex` et `pagegarde.tex` (rapports du Jalon 1), `generate_tex.py` et `generate_tex_final.py` (tableaux, figures et chiffres générés depuis `results/`) |
| `rapport/captures/` | captures d'écran : Spark Master, Spark UI (DAG, plan SQL, onglet Structured Streaming), MinIO, tableau de bord, sous-graphes suspects |
| `presentation/` | présentations PowerPoint (`.pptx`, avec notes de l'orateur) et leurs exports PDF : **soutenance finale** (Parties 1 à 6) et Jalon 1 |

## Versions

| Composant | Version |
|---|---|
| Apache Spark | **3.5.10** (Scala 2.12.18, Java 17, Python 3.10) — image `apache/spark:3.5.10-scala2.12-java17-python3-ubuntu` |
| Connecteurs Spark | `hadoop-aws` 3.3.4 + `aws-java-sdk-bundle` 1.12.262 (Hadoop 3.3.4 embarqué), `spark-sql-kafka-0-10_2.12` 3.5.10 + `kafka-clients` 3.4.1, `delta-spark_2.12` 3.2.1 |
| GraphFrames | **0.9.3** : jar `graphframes-spark3_2.12-0.9.3.jar` + paquet Python `graphframes-py` 0.9.3 |
| GraphX | `spark-graphx_2.12-3.5.10.jar`, livré avec la distribution Spark (aucune installation) |
| Delta Lake | `delta-spark_2.12` 3.2.1 (jar) + paquet Python `delta-spark` 3.2.1 |
| Apache Kafka | **3.9.2**, mode KRaft (image `apache/kafka:3.9.2`) |
| MinIO | `RELEASE.2026-08-04` (image communautaire `pgsty/minio`), client `mc` `RELEASE.2026-11-12` (`pgsty/mc`) |
| Python (image) | JupyterLab 4.6, ipykernel 7.3, pandas 2.2.3, numpy 1.26.4, pyarrow 16.1.0, kafka-python 3.0, networkx 3.4, matplotlib 3.9 |

**Comment GraphFrames est ajouté.** Le `Dockerfile` télécharge le jar depuis Maven Central dans `/opt/spark/jars`
(classpath du driver et des executors) et installe `graphframes-py` avec `pip --no-deps` pour ne pas réinstaller
PySpark. L'artefact `spark3_2.12` est celui compilé pour Spark 3.5 et Scala 2.12. Équivalent sans reconstruire
l'image : `--packages io.graphframes:graphframes-spark3_2.12:0.9.3`.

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
| Spark UI de l'application en cours (notebook, `spark-submit`, `spark-shell`) | http://localhost:4040 | — |
| Spark UI du pipeline (onglet *Structured Streaming*) | http://localhost:4050 | — |
| **Tableau de bord conformité** | http://localhost:8050 (`?theme=light` pour le thème clair) | — |
| Spark History Server | http://localhost:18080 | — |
| Console MinIO | http://localhost:9001 | `minioadmin` / `minioadmin` |
| Kafka (depuis l'hôte) | `localhost:9092` (depuis les conteneurs : `kafka:29092`) | — |

> Le cluster n'a que 4 cœurs (2 Workers × 2) : **une seule application Spark tourne à la fois.** Arrêter le pipeline
> avant d'exécuter un notebook ou un `spark-submit`, et inversement.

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

### Jalon 1 — notebooks 01 à 03

Ouvrir JupyterLab (http://localhost:8888) et exécuter dans l'ordre `01` → `02` → `03` (la Partie 3 réutilise les
résultats de la Partie 2). Chaque notebook termine par `spark.stop()` pour libérer les 4 cœurs du cluster. Exécution
sans interface :

```bash
docker compose exec jupyter jupyter nbconvert --to notebook --execute --inplace notebooks/01_partie1_cluster.ipynb
docker compose exec jupyter jupyter nbconvert --to notebook --execute --inplace notebooks/02_partie2_rdd.ipynb
docker compose exec jupyter jupyter nbconvert --to notebook --execute --inplace notebooks/03_partie3_sparksql.ipynb
```

### Jalon 2 — Partie 4 : Structured Streaming

```bash
# Générateur en continu : 20 événements par seconde dans le topic transactions (débit : PRODUCER_RATE dans .env)
docker compose --profile stream up -d producer

# Trois démonstrations enchaînées dans le sink console, pendant que le flux brut est écrit en Bronze (≈ 6 minutes)
docker compose exec jupyter spark-submit streaming/partie4_streaming.py > results/partie4_console.log
```

| Phase | Requête | Sink |
|---|---|---|
| A | flux décodé avec `from_json` et le schéma de la Partie 3 | console, `outputMode("append")` |
| B | nombre de transactions par ville et par statut | console, `outputMode("complete")` |
| C | même comptage par fenêtre de 10 minutes, watermark de 10 minutes sur `event_time` | console, `outputMode("update")` |
| en continu | message Kafka brut (valeur JSON intacte, partition, offset) | `lake/bronze/transactions_raw/`, checkpoint dédié |

Options utiles : `--phases C` (une seule phase), `--duree-watermark 600`, `--sans-bronze`. Le notebook
`04_partie4_streaming.ipynb` relit le journal et vérifie le compteur `numRowsDroppedByWatermark` en recalculant, à
partir de Kafka, les lignes ignorées de chaque micro-batch.

### Jalon 2 — Partie 5 : pipeline de production

```bash
docker compose --profile stream up -d pipeline       # driver Spark dédié, relancé automatiquement (restart: unless-stopped)
docker compose logs -f pipeline                      # démarrage des cinq requêtes, erreurs éventuelles
```

| Requête | Traitement | Sortie |
|---|---|---|
| `bronze_transactions_raw` | message brut | JSON `lake/bronze/transactions_raw/` |
| `silver_transactions_clean` | validation, `dropDuplicatesWithinWatermark(["tx_id", "status"])`, jointure flux-statique avec les commerçants, `amount_band` | Parquet `lake/silver/transactions_clean/`, partitionné par `city` et `date` |
| `gold_kpi_city_10min` | fenêtre *tumbling* de 10 minutes par ville | Delta `lake/gold/kpi_city_10min/` (`MERGE`) |
| `gold_reject_rate_sliding` | fenêtre *sliding* 10 minutes / 5 minutes : taux de rejet par ville | Delta `lake/gold/reject_rate_city_sliding/` (`MERGE`) |
| `gold_device_sessions` | fenêtre de session (5 minutes d'inactivité) par `device_id` | Delta `lake/gold/device_sessions/` |

Chaque requête a son checkpoint dans `lake/checkpoints/<requête>/`. Structured Streaming ne valide pas ses offsets
dans Kafka (seul le checkpoint fait foi) : un `StreamingQueryListener` publie donc, après chaque micro-batch, les
offsets traités dans un consumer group de supervision `sahlpay-<requête>`, ce qui rend le retard visible avec l'outil
standard `kafka-consumer-groups.sh`. La progression est aussi journalisée dans `results/streaming/partie5_progress.jsonl`.

**Arrêt, reprise et preuve d'absence de perte et de doublon :**

```bash
bash scripts/demo_reprise.sh        # arrêt du pipeline, 2 minutes de production, reprise ; journal : results/partie5_reprise.log

# Contrôle final : vider le topic, arrêter le pipeline, comparer Kafka, les checkpoints et le lake
docker compose --profile stream stop producer
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 \
        --describe --all-groups                                            # attendre LAG = 0 sur les cinq groupes
docker compose --profile stream stop pipeline
docker compose exec jupyter spark-submit streaming/controle_reprise.py --etiquette final
```

Le contrôle écrit `results/streaming/controle_final.json` : chaque couple (partition, offset) validé par le checkpoint
est présent une seule fois en Bronze, et (`tx_id`, `status`) est unique en Silver.

**Tableau de bord** (http://localhost:8050) : le service `dashboard` relit les tables Gold toutes les 10 secondes sans
Spark (il rejoue lui-même le journal de transactions Delta avec pyarrow) et reste donc disponible pendant que le
pipeline occupe le cluster. Il affiche l'activité par fenêtre de 10 minutes, le taux de rejet glissant, les sessions
par appareil, l'état du pipeline, et les cas inhabituels de la Partie 6 avec leur sous-graphe.

### Jalon 2 — Partie 6 : graphes

```bash
# Pipeline arrêté. Le notebook construit le graphe depuis Silver, l'exporte en Parquet, cherche les motifs avec
# GraphFrames, puis lance lui-même le script GraphX et compare les deux résultats.
docker compose exec jupyter jupyter nbconvert --to notebook --execute --inplace notebooks/06_partie6_graphes.ipynb

# Le script GraphX (Scala) se lance aussi seul, avec le REPL livré dans la distribution Spark :
docker compose exec jupyter spark-shell --master spark://spark-master:7077 \
        --conf spark.driver.host=jupyter -i graphx/AnalyseGraphX.scala
```

- Sommets : comptes, appareils, commerçants. Arêtes agrégées : `USES_DEVICE`, `PAYS`, `TRANSFERS_TO` ; les arêtes
  orphelines sont exclues.
- Tables échangées entre les deux API : `lake/silver/graph/vertices` et `lake/silver/graph/edges` (Parquet).
- Sorties : `lake/gold/graph_analysis/` (cas inhabituels, partitionné par `anomaly_type`),
  `lake/gold/graphx_wallet_metrics/` (degrés, composante, PageRank par compte), `results/partie6_graphes.json`,
  `results/partie6_graphx.json` et `results/partie6_graphx.log`.

Les notebooks 04 à 06 sont écrits dans `notebooks/src/` puis convertis :

```bash
docker compose exec jupyter python3 scripts/py_vers_notebook.py notebooks/src/06_partie6_graphes.py notebooks/06_partie6_graphes.ipynb
for nb in 04_partie4_streaming 05_partie5_pipeline 06_partie6_graphes; do
  docker compose exec jupyter jupyter nbconvert --to notebook --execute --inplace notebooks/$nb.ipynb
done
```

### Preuves demandées

| Preuve | Commande ou emplacement |
|---|---|
| UI du Spark Master avec 2 Workers | http://localhost:8080, `rapport/captures/final_master_ui.png` |
| DAG et stages (Parties 2 et 3) | History Server (http://localhost:18080), `rapport/captures/p2_dag_*.png`, `p3_sql_plan_*.png` |
| `explain(True)` | `notebooks/03_partie3_sparksql.ipynb`, `results/explain_jointure.txt` |
| Sink console, plusieurs micro-batches | `results/partie4_console.log` |
| Inventaire du lake | `docker compose run --rm mc ls --recursive local/lake/` → `results/mc_ls_lake_final.txt` |
| `DESCRIBE HISTORY` de la table Gold Delta | `notebooks/05_partie5_pipeline.ipynb`, `results/partie5_describe_history.txt` |
| `kafka-consumer-groups.sh --describe` | `results/partie5_reprise.log`, `results/kafka_consumer_groups_final.txt` |
| Reprise sans perte ni doublon | `results/streaming/controle_avant_arret.json`, `controle_final.json`, `results/partie5_controle_final.log` |
| Graphe, motifs, GraphX, comparaison des degrés, cas suspects | `notebooks/06_partie6_graphes.ipynb`, `results/partie6_graphx.log`, `rapport/captures/p6_sous_graphes_suspects.png` |

```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 \
        --describe --topic transactions                                                 # topic à 3 partitions
```

### Rapport (LaTeX)

Le rapport est écrit en LaTeX (XeLaTeX : polices Fira Sans/Fira Mono, TikZ, tcolorbox, fontawesome5). Les tableaux,
graphiques et chiffres sont générés depuis `results/`, donc toujours cohérents avec les notebooks.

```bash
python rapport/latex/generate_tex.py          # fragments du Jalon 1 (rapport/latex/generated/)
python rapport/latex/generate_tex_final.py    # fragments du rapport final (Parties 4 à 6, valeurs, inventaire du lake)
cd rapport/latex
tectonic -X compile rapport_final.tex         # rapport final, 10 pages (ou : xelatex, deux passes)
tectonic -X compile rapport_court.tex         # rapport du Jalon 1, 10 pages
tectonic -X compile rapport.tex               # rapport du Jalon 1, version complète
```

Les informations de la page de garde (binôme, professeur, classe, année) sont des macros en tête de `preambule_final.tex` (rapport final) et de `preambule.tex` (rapports du Jalon 1).

### Présentations

- `presentation/SahlPay_Final_Presentation.pptx` : **soutenance finale**, 12 diapositives (vue d'ensemble, rappel du
  Jalon 1, Structured Streaming et watermark, pipeline Bronze / Silver / Gold, exactly-once et reprise, analyse de
  graphes, bilan) avec graphiques PowerPoint natifs et notes de l'orateur (environ 9 minutes, suivies de la
  démonstration du tableau de bord). Les chiffres sont ceux du rapport final. Export : `SahlPay_Final_Presentation.pdf`.
- `presentation/SahlPay_Jalon1_Presentation.pptx` : 11 diapositives du Jalon 1 (contexte, architecture, Parties 1 à 3,
  bilan), avec notes de l'orateur. Export : `SahlPay_Jalon1_Presentation.pdf`.

## Générateur `producer.py`

Conforme à la description du sujet (§ 2.1) : un événement JSON par changement d'état (`INITIATED`, `AUTHORIZED`,
`COMPLETED`, `REJECTED`, `REVERSED`), types `P2M`/`P2P`, canaux `APP`/`QR`/`USSD`, ≈ 5 % d'événements en retard
(jusqu'à 15 min), ≈ 2 % de doublons (même `tx_id` et même `status`) et des scénarios de fraude injectés (appareils
partagés, transferts circulaires A → B → C → A, comptes collecteurs). Le tirage est déterministe (`--seed 42`).

- `--mode file` : historique du Jalon 1 ; les scénarios injectés sont décrits dans `data/injected_scenarios.json`.
- `--mode kafka --rate 20` : flux continu ; les scénarios sont décrits dans `data/injected_scenarios_kafka.json`
  (non versionné), qui ne sert qu'à évaluer la détection de la Partie 6. Le générateur mémorise le prochain numéro de
  transaction dans `data/.producer_kafka_state.json` pour reprendre sans réutiliser un `tx_id`.

Si l'enseignant fournit son propre `producer.py` / `merchants.json`, il suffit de les substituer et de relancer les
étapes ci-dessus.

## Dépannage

- **Port 8080 déjà utilisé** (ex. service Windows PEMHTTPD installé avec PostgreSQL) : `SPARK_MASTER_UI_PORT=8090` dans `.env`.
- **« Initial job has not accepted any resources »** : une autre application occupe les 4 cœurs ; arrêter sa session
  (`spark.stop()`) ou le pipeline (`docker compose --profile stream stop pipeline`).
- **Repartir d'un flux vide** : arrêter `producer` et `pipeline`, puis supprimer dans MinIO `lake/checkpoints/`,
  `lake/bronze/transactions_raw/`, `lake/silver/transactions_clean/` et `lake/gold/` ; un checkpoint ne doit jamais
  être supprimé sans les données qu'il décrit.
- **Conflit de nom de conteneur** : les conteneurs sont préfixés `sahlpay-` pour ne pas entrer en collision avec d'autres TP.
- Arrêt : `docker compose --profile stream stop` (données conservées) ou `docker compose --profile stream down`
  (conteneurs supprimés, volumes conservés) ; `docker compose down -v` efface aussi Kafka, MinIO et les journaux Spark.
