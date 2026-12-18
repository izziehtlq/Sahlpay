# %% [markdown]
# # Partie 4 — Structured Streaming depuis Kafka
#
# **Projet SahlPay — Jalon 2.** On passe du batch au temps réel : `producer.py --mode kafka --rate 20`
# publie 20 événements par seconde dans le topic `transactions`, et Spark les lit comme une
# **table infinie** à laquelle chaque micro-batch ajoute des lignes.
#
# Le traitement est le script `streaming/partie4_streaming.py`, lancé sur le cluster ; le sink
# console écrit dans la sortie standard du driver, conservée dans `results/partie4_console.log` :
#
# ```bash
# docker compose --profile stream up -d producer
# docker compose exec jupyter spark-submit streaming/partie4_streaming.py > results/partie4_console.log
# ```
# Ce notebook présente le code, les sorties du sink console, la couche Bronze, puis vérifie sur
# les journaux ce que devient un événement en retard.

# %%
import inspect
import json
import re
import sys
from pathlib import Path

import pandas as pd
from IPython.display import Code
from pyspark.sql import functions as F

sys.path.insert(0, "/opt/workspace/streaming")
import commun
import partie4_streaming
from commun import BRONZE_RAW, KAFKA_BOOTSTRAP, RESULTATS, SCHEMA_TX, TOPIC

spark = commun.creer_session("SahlPay-P4-Analyse", partitions_shuffle=8)
sc = spark.sparkContext
RESULTS = Path("/opt/workspace/results")
bilan: dict = {}
pd.set_option("display.max_colwidth", 120)
print(spark.version, "|", sc.master, "|", sc.applicationId)

# %% [markdown]
# ## 1. Lecture du topic et décodage
# `readStream.format("kafka")` rend des colonnes binaires (`key`, `value`) et les coordonnées du
# message (`partition`, `offset`, `timestamp`). `from_json` applique le schéma explicite de la
# Partie 3 : pas d'inférence possible sur un flux.

# %%
Code(inspect.getsource(commun.lire_kafka) + "\n\n" + inspect.getsource(commun.brut) + "\n\n"
     + inspect.getsource(commun.decoder), language="python")

# %% [markdown]
# Les trois démonstrations console et l'écriture Bronze :

# %%
Code(inspect.getsource(partie4_streaming.main), language="python")

# %% [markdown]
# ## 2. Sink console : plusieurs micro-batches successifs

# %%
console = (RESULTS / "partie4_console.log").read_text(encoding="utf-8")
morceaux = re.split(r"\n?={100}\n", console)
phases = {m.split(" ")[1]: (m.strip(), morceaux[i + 1]) for i, m in enumerate(morceaux[:-1])
          if m.startswith("PHASE ")}


def extrait(phase: str, micro_batches: int = 3, premier: int = 0) -> None:
    """Affiche `micro_batches` micro-batches consécutifs d'une phase, à partir du numéro `premier`."""
    titre, corps = phases[phase]
    lots = re.split(r"(?m)^(?=-{20,}\nBatch: \d+\n)", corps)       # lots[0] : ce qui précède le premier micro-batch
    print(titre)
    print("".join(lots[1 + premier:1 + premier + micro_batches]).rstrip())


print(morceaux[1].strip(), "\n")
extrait("A")

# %% [markdown]
# **Mode `append`** : chaque micro-batch n'émet que les nouvelles lignes (6 affichées sur les
# quelques centaines lues toutes les 15 secondes).

# %%
extrait("B")

# %% [markdown]
# **Mode `complete`** : l'agrégation n'a pas de fenêtre, la table de résultat entière est réémise
# à chaque micro-batch et les compteurs ne font que croître.

# %%
# Phase C du dernier lancement, autour du premier micro-batch où des lignes sont ignorées
rejets = [int(m.group(1)) for m in re.finditer(r"\[progression\] batch (\d+) .*hors watermark (\d+)", phases["C"][1])
          if int(m.group(2)) > 0]
extrait("C", micro_batches=4, premier=max(rejets[0] - 2, 0) if rejets else 0)

# %% [markdown]
# **Mode `update`** avec watermark : seules les fenêtres modifiées par le micro-batch sont émises.
# Les lignes `[progression]` viennent de `query.lastProgress` : on y lit le watermark, soit le
# plus grand `event_time` déjà vu moins 10 minutes. Il vaut 1970 au premier micro-batch (rien n'a
# encore été vu) puis avance avec le flux. L'extrait est pris au moment où le watermark dépasse la
# fin d'une fenêtre : avant, cette fenêtre est encore mise à jour par les retardataires ; après,
# son état est libéré (« fenêtres en mémoire » diminue) et ses retardataires sont ignorés.

# %%
nb_batches = {}
for i, m in enumerate(morceaux[:-1]):
    if m.startswith("PHASE "):
        lettre = m.split(" ")[1]
        nb_batches[lettre] = nb_batches.get(lettre, 0) + len(re.findall(r"\nBatch: \d+\n", morceaux[i + 1]))
bilan["micro_batches_console"] = nb_batches
print("Micro-batches affichés par phase, tous lancements confondus :", nb_batches)

# %% [markdown]
# ## 3. Couche Bronze : le flux brut en JSON
# Une ligne par message Kafka : la valeur JSON d'origine, intacte, et ses coordonnées
# `(partition, offset)`. Le dossier est partitionné par date d'ingestion et la requête a son
# propre checkpoint (`lake/checkpoints/bronze_transactions_raw`).

# %%
Code(inspect.getsource(commun.demarrer_bronze), language="python")

# %%
lecture_bronze = spark.read.json(BRONZE_RAW, schema="kafka_key STRING, value STRING, topic STRING, `partition` INT, "
                                                   "`offset` BIGINT, kafka_timestamp TIMESTAMP, ingest_date DATE")
# Nombre de fichiers : à demander avant la mise en cache (une fois le plan en cache, Spark ne
# remonte plus aux fichiers et input_file_name() renvoie une chaîne vide).
n_fichiers = len(lecture_bronze.inputFiles())
bronze = lecture_bronze.cache()
sc.setJobGroup("p4-bronze", "P4 Lecture de la couche Bronze")
n_bronze = bronze.count()
decodes = bronze.withColumn("tx", F.from_json("value", SCHEMA_TX))
n_illisibles = decodes.filter(F.col("tx.tx_id").isNull()).count()
print(f"Bronze : {n_bronze} messages dans {n_fichiers} fichiers JSON | messages non décodables : {n_illisibles}")
bronze.select("partition", "offset", "kafka_timestamp", "value").orderBy("partition", "offset").show(4, truncate=False)
bronze.groupBy("ingest_date", "partition").agg(F.count("*").alias("messages"), F.min("offset").alias("premier_offset"),
                                               F.max("offset").alias("dernier_offset")) \
      .orderBy("ingest_date", "partition").show()
bilan["bronze"] = {"messages": n_bronze, "fichiers": n_fichiers, "non_decodables": n_illisibles}

# %% [markdown]
# ## 4. Watermark de 10 minutes : que devient un événement en retard ?
# Le générateur retarde environ 5 % des événements de 1 à 15 minutes. La requête de la phase C
# garde en mémoire une fenêtre tant que le watermark n'a pas dépassé sa fin ; à la fin du
# micro-batch, les fenêtres dépassées sont retirées de l'état. Une ligne qui arrive ensuite pour
# une fenêtre déjà retirée est ignorée et comptée dans `numRowsDroppedByWatermark`.
#
# La règle exacte de Spark 3.5 : dans le micro-batch *n*, une ligne est ignorée si
# `fin de fenêtre <= watermark du micro-batch n-1` (c'est ce watermark qui a servi à retirer les
# fenêtres de l'état). Le compteur est incrémenté **après** la pré-agrégation : il compte les
# couples (fenêtre, ville) écartés, pas les événements.
#
# On le vérifie avec le journal de la requête (`results/streaming/partie4_progress.jsonl`) : chaque
# micro-batch y note sa plage d'offsets et son watermark. On relit donc dans Kafka les messages de
# chaque micro-batch et on recalcule leur sort.

# %%
journal = [json.loads(l) for l in (RESULTATS / "partie4_progress.jsonl").read_text(encoding="utf-8").splitlines() if l]
# Les deux derniers lancements de la phase C. Dans le premier, aucune ligne n'est ignorée : tous
# les retardataires tombent dans une fenêtre encore ouverte. Le second est à cheval sur la
# fermeture d'une fenêtre de 10 minutes bien remplie : ses retardataires sont ignorés.
avec_donnees = {l["runId"] for l in journal if l.get("name") == "p4_console_watermark" and l.get("numInputRows", 0) > 0}
lancements = [l for l in journal if l.get("evenement") == "demarrage" and l.get("runId") in avec_donnees][-2:]
lots, watermarks = [], {}
for numero, lancement in enumerate(lancements, start=1):
    for l in journal:
        if l.get("runId") == lancement["runId"] and "batchId" in l:
            if (l.get("eventTime") or {}).get("watermark"):
                watermarks[(numero, l["batchId"])] = l["eventTime"]["watermark"]
            if l.get("numInputRows", 0) > 0:
                lots.append({**l, "lancement": numero})


def watermark_precedent(lancement: int, batch: int) -> str:
    """Watermark du micro-batch précédent : celui qui a servi à purger l'état."""
    anterieurs = [b for (n, b) in watermarks if n == lancement and b < batch]
    return watermarks[(lancement, max(anterieurs))] if anterieurs else "1970-01-01T00:00:00.000Z"


suivi = pd.DataFrame([{
    "lancement": l["lancement"], "batch": l["batchId"], "début": l["timestamp"][11:19], "lignes lues": l["numInputRows"],
    "event_time max": l["eventTime"]["max"][11:19], "watermark": l["eventTime"]["watermark"][:19].replace("T", " "),
    "fenêtres en mémoire": l["stateOperators"][0]["numRowsTotal"],
    "ignorées (hors watermark)": l["stateOperators"][0]["numRowsDroppedByWatermark"]} for l in lots])
suivi

# %%
plages = spark.createDataFrame(
    [(l["lancement"], l["batchId"], watermark_precedent(l["lancement"], l["batchId"]), l["eventTime"]["watermark"], int(p),
      int(((l["sources"][0].get("startOffset") or {}).get(TOPIC) or {}).get(p, 0)), int(fin))
     for l in lots for p, fin in l["sources"][0]["endOffset"][TOPIC].items()],
    "lancement INT, batch INT, watermark STRING, watermark_du_batch STRING, p INT, debut BIGINT, fin BIGINT") \
    .withColumn("watermark", F.to_timestamp("watermark")) \
    .withColumn("watermark_du_batch", F.to_timestamp("watermark_du_batch"))

kafka = (spark.read.format("kafka").option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP).option("subscribe", TOPIC)
         .option("startingOffsets", "earliest").option("endingOffsets", "latest").load()
         .select("partition", "offset", F.col("timestamp").alias("arrivee"),
                 F.from_json(F.col("value").cast("string"), SCHEMA_TX).alias("tx"))
         .select("partition", "offset", "arrivee", "tx.tx_id", "tx.status", "tx.city", "tx.event_time"))

evenements = (kafka.join(F.broadcast(plages), (F.col("partition") == F.col("p"))
                         & (F.col("offset") >= F.col("debut")) & (F.col("offset") < F.col("fin")))
              .withColumn("retard_min", F.round((F.col("arrivee").cast("double") - F.col("event_time").cast("double")) / 60, 1))
              .withColumn("fenetre_fin", F.window("event_time", "10 minutes").getField("end"))
              .withColumn("ignore", F.coalesce(F.col("fenetre_fin") <= F.col("watermark"), F.lit(False)))
              .cache())

sc.setJobGroup("p4-watermark", "P4 Recalcul du sort des événements en retard")
recalcul = evenements.groupBy("lancement", "batch").agg(
    F.count("*").alias("lignes_relues"),
    F.sum(F.col("ignore").cast("int")).alias("evenements_ignores"),
    F.countDistinct(F.when(F.col("ignore"), F.struct("fenetre_fin", "city"))).alias("ignorees_recalculees"),
    # variantes de contrôle : watermark du micro-batch courant, et comptage par partition Kafka
    F.countDistinct(F.when(F.col("fenetre_fin") <= F.col("watermark_du_batch"), F.struct("fenetre_fin", "city"))).alias("variante_watermark_courant"),
    F.countDistinct(F.when(F.col("ignore"), F.struct("partition", "fenetre_fin", "city"))).alias("variante_par_partition")).toPandas()
verification = suivi[["lancement", "batch", "début", "lignes lues", "ignorées (hors watermark)"]] \
    .merge(recalcul, on=["lancement", "batch"]).sort_values(["lancement", "batch"])
concordance = bool((verification["ignorées (hors watermark)"] == verification["ignorees_recalculees"]).all()
                   and (verification["lignes lues"] == verification["lignes_relues"]).all())
print(f"Couples (fenêtre, ville) ignorés d'après Spark : {int(verification['ignorées (hors watermark)'].sum())} | "
      f"d'après notre recalcul : {int(verification['ignorees_recalculees'].sum())} "
      f"(soit {int(verification['evenements_ignores'].sum())} événements) | concordance par micro-batch : {concordance}")
verification[verification.batch > 0]

# %%
# Répartition des événements selon leur retard à l'arrivée (hors premier micro-batch, qui relit l'historique)
tranches = (evenements.filter(F.col("batch") > 0)
            .withColumn("retard", F.when(F.col("retard_min") < 1, "1. à l'heure (< 1 min)")
                                   .when(F.col("retard_min") <= 10, "2. en retard de 1 à 10 min")
                                   .otherwise("3. en retard de plus de 10 min"))
            .groupBy("lancement", "retard").agg(F.count("*").alias("evenements"),
                                                F.sum(F.col("ignore").cast("int")).alias("ignores"))
            .orderBy("lancement", "retard").toPandas())
tranches["part ignorée"] = (tranches.ignores / tranches.evenements).round(3)
bilan["retards"] = tranches.to_dict("records")
tranches

# %% [markdown]
# ### Exemples tirés des journaux
# Des événements arrivés avec 13 à 15 minutes de retard, ignorés ou comptés selon l'état de leur
# fenêtre, et un événement en retard de quelques minutes seulement :

# %%
colonnes = ["lancement", "batch", "tx_id", "status", "city", "event_time", "arrivee", "retard_min", "watermark", "fenetre_fin", "ignore"]
tres_en_retard = evenements.filter((F.col("retard_min") >= 13) & (F.col("batch") > 0))
exemple_ignore = tres_en_retard.filter("ignore").orderBy(F.desc("retard_min")).select(colonnes).limit(2).toPandas()
exemple_garde = tres_en_retard.filter("NOT ignore").orderBy(F.desc("retard_min")).select(colonnes).limit(2).toPandas()
exemple_leger = (evenements.filter((F.col("retard_min").between(3, 8)) & (F.col("batch") > 0))
                 .orderBy(F.desc("lancement"), "batch").select(colonnes).limit(1).toPandas())
exemples = pd.concat([exemple_ignore, exemple_garde, exemple_leger], ignore_index=True)
bilan["exemples_retard"] = json.loads(exemples.to_json(orient="records", date_format="iso"))
bilan["watermark"] = {"lancements": len(lancements), "micro_batches": len(lots),
                      "lignes_ignorees_spark": int(verification["ignorées (hors watermark)"].sum()),
                      "lignes_ignorees_recalcul": int(verification["ignorees_recalculees"].sum()),
                      "evenements_ignores": int(verification["evenements_ignores"].sum()),
                      "evenements_tres_en_retard": int(tres_en_retard.count()),
                      "dont_ignores": int(tres_en_retard.filter("ignore").count()),
                      "concordance": concordance,
                      "par_lancement": verification[verification.batch > 0].groupby("lancement").agg(
                          micro_batches=("batch", "count"), debut=("début", "min"), fin=("début", "max"),
                          lignes=("lignes lues", "sum"), ignorees_spark=("ignorées (hors watermark)", "sum"),
                          evenements_ignores=("evenements_ignores", "sum")).reset_index().to_dict("records")}
exemples

# %% [markdown]
# **Lecture.** La colonne `watermark` est celle qui décide : le watermark du micro-batch précédent.
# Un événement arrivé 15 minutes après son `event_time` n'est pas toujours perdu :
# tout dépend de sa fenêtre. Si elle est déjà fermée quand il arrive (`fenetre_fin <= watermark`),
# il est ignoré : le compteur de sa fenêtre, déjà émis, ne bouge plus et l'état a été libéré. Si
# sa fenêtre est encore ouverte, il est compté et la fenêtre est réémise (mode `update`). Dans les
# deux cas l'événement reste dans la couche Bronze : rien n'empêche un recalcul batch exact.
# Avec un retard de quelques minutes, inférieur au watermark, l'événement est toujours compté.
#
# Le watermark est donc un compromis : plus il est long, moins on ignore d'événements, mais plus
# l'état gardé en mémoire est gros et plus les résultats définitifs (mode `append`) tardent.

# %% [markdown]
# ## 5. Modèle source → transformation → sink, déclencheurs et modes de sortie
# | Notion | Dans ce projet |
# |---|---|
# | **Source** | topic Kafka `transactions`, rejouable : on peut relire n'importe quelle plage d'offsets |
# | **Table infinie** | chaque message est une ligne ajoutée ; la requête est écrite comme en batch |
# | **Transformation** | `from_json`, filtres, `groupBy`, `window`, exécutés de façon incrémentale |
# | **Sink** | console (démonstration), fichiers JSON (Bronze), Parquet et Delta en Partie 5 |
# | **Micro-batch** — `trigger(processingTime="15 seconds")` | un job Spark toutes les 15 s sur les nouveaux offsets ; latence de l'ordre de la seconde, garanties exactly-once, tous les opérateurs disponibles |
# | **Continu** — `trigger(continuous="1 second")` | tâches longues qui traitent ligne à ligne, latence de l'ordre de la milliseconde, mais at-least-once et limité aux projections et filtres (ni agrégation, ni jointure) |
# | **append** | n'émet que les lignes nouvelles et définitives (phase A ; avec agrégation : une fenêtre n'est émise qu'une fois le watermark passé) |
# | **update** | n'émet que les lignes de résultat modifiées par le micro-batch (phase C) |
# | **complete** | réémet toute la table de résultat ; réservé aux agrégations, l'état n'est jamais purgé (phase B) |

# %%
(RESULTS / "partie4_streaming.json").write_text(json.dumps(bilan, indent=2, ensure_ascii=False, default=str) + "\n",
                                                 encoding="utf-8")
print("Bilan écrit dans results/partie4_streaming.json")
spark.stop()
