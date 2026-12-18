# %% [markdown]
# # Partie 5 — Pipeline de production Spark–Kafka
#
# **Projet SahlPay — Jalon 2.** Le pipeline est un driver Spark longue durée
# (`streaming/partie5_pipeline.py`, service Docker `pipeline`) qui fait tourner cinq requêtes
# Structured Streaming, chacune avec son checkpoint dans `lake/checkpoints/` :
#
# | Requête | Traitement | Sink | Mode |
# |---|---|---|---|
# | `bronze_transactions_raw` | message Kafka brut | JSON `bronze/transactions_raw/` | append |
# | `silver_transactions_clean` | nettoyage, dédoublonnage, jointure `merchants`, `amount_band` | Parquet `silver/transactions_clean/` (city, date) | append |
# | `gold_kpi_city_10min` | fenêtre **tumbling** de 10 min par ville | Delta `gold/kpi_city_10min/` (MERGE) | update |
# | `gold_reject_rate_sliding` | fenêtre **sliding** 10 min / 5 min : taux de rejet | Delta `gold/reject_rate_city_sliding/` (MERGE) | update |
# | `gold_device_sessions` | fenêtre de **session** (5 min d'inactivité) par appareil | Delta `gold/device_sessions/` | append |
#
# ```bash
# docker compose --profile stream up -d producer pipeline     # générateur + pipeline
# bash scripts/demo_reprise.sh                                # arrêt, 2 minutes d'attente, reprise
# ```
# Ce notebook ne relance pas le flux : il **relit en batch** ce que le pipeline a écrit et les
# journaux qu'il a laissés (`results/streaming/`), pour vérifier chaque point du sujet.

# %%
import inspect
import json
import statistics
import sys
import time
from pathlib import Path

import pandas as pd
from IPython.display import Code
from pyspark.sql import Window
from pyspark.sql import functions as F

sys.path.insert(0, "/opt/workspace/streaming")
import commun
import controle_reprise
import partie5_pipeline as pipeline
from commun import (BRONZE_RAW, CHECKPOINTS, GOLD_KPI, GOLD_REJET, GOLD_SESSIONS, KAFKA_BOOTSTRAP,
                    RESULTATS, SILVER_CLEAN, TOPIC)

spark = commun.creer_session("SahlPay-P5-Analyse", partitions_shuffle=8)
sc = spark.sparkContext
RESULTS = Path("/opt/workspace/results")
bilan: dict = {}
pd.set_option("display.max_colwidth", 120)
print(spark.version, "|", sc.master, "|", sc.applicationId)

# %% [markdown]
# ## 1. Nettoyage, dédoublonnage et enrichissement
# Le code ci-dessous est celui que le pipeline exécute (module `streaming/commun.py`).

# %%
Code(inspect.getsource(commun.nettoyer) + "\n\n" + inspect.getsource(commun.enrichir), language="python")

# %%
silver = spark.read.parquet(SILVER_CLEAN).cache()
sc.setJobGroup("p5-silver", "P5 Lecture de la couche Silver")
n_silver = silver.count()
n_cles = silver.select("tx_id", "status").distinct().count()
print(f"Silver : {n_silver} lignes | couples (tx_id, status) distincts : {n_cles} | doublons restants : {n_silver - n_cles}")
silver.printSchema()
silver.select("tx_id", "type", "payee_id", "status", "amount_mad", "amount_band", "merchant_name",
              "merchant_category", "city", "date").show(6, truncate=False)

# %%
sc.setJobGroup("p5-silver-controles", "P5 Contrôles de l'enrichissement")
print("Paiements P2M sans commerçant trouvé dans le référentiel :",
      silver.filter((F.col("type") == "P2M") & F.col("merchant_name").isNull()).count())
print("Transferts P2P (pas de commerçant, jointure gauche) :",
      silver.filter(F.col("type") == "P2P").count())
silver.groupBy("amount_band").agg(F.count("*").alias("evenements"),
                                  F.round(F.min("amount_mad"), 2).alias("min_mad"),
                                  F.round(F.max("amount_mad"), 2).alias("max_mad")).orderBy("min_mad").show()
print("Partitions Silver (city, date) :")
partitions = silver.groupBy("city", "date").count().orderBy("city", "date")
partitions.show(30)
bilan["silver"] = {"lignes": n_silver, "cles_distinctes": n_cles, "partitions": partitions.count()}

# %% [markdown]
# ## 2. Fenêtrage
# Les trois agrégations partent du même flux nettoyé ; seul le type de fenêtre change.

# %%
Code(inspect.getsource(pipeline.kpi_tumbling) + "\n\n" + inspect.getsource(pipeline.taux_rejet_sliding)
     + "\n\n" + inspect.getsource(pipeline.sessions_appareil), language="python")

# %% [markdown]
# ### Fenêtre tumbling de 10 minutes — `gold/kpi_city_10min/` (Delta Lake, relu en batch)

# %%
kpi = spark.read.format("delta").load(GOLD_KPI).cache()
sc.setJobGroup("p5-gold-kpi", "P5 Lecture batch de la table Delta Gold")
print(f"Table Gold : {kpi.count()} lignes (ville, fenêtre) | fenêtres : {kpi.select('window_start').distinct().count()}")
kpi.orderBy(F.desc("window_start"), F.desc("nb_transactions")).show(12, truncate=False)

# %%
vue_fenetres = (kpi.groupBy("window_start").pivot("city")
                .agg(F.first("nb_transactions")).orderBy("window_start").toPandas().set_index("window_start"))
vue_fenetres["TOTAL"] = vue_fenetres.sum(axis=1)
vue_fenetres

# %% [markdown]
# ### Fenêtre sliding de 10 minutes glissant toutes les 5 minutes — taux de rejet
# Chaque événement appartient à deux fenêtres qui se chevauchent : on le voit sur les bornes.

# %%
rejet = spark.read.format("delta").load(GOLD_REJET).cache()
print(f"Lignes : {rejet.count()}")
rejet.filter(F.col("city") == "Casablanca").orderBy("window_start") \
     .select("window_start", "window_end", "city", "nb_rejected", "nb_completed", "nb_denouees", "taux_rejet") \
     .show(12, truncate=False)
rejet.groupBy("city").agg(F.sum("nb_rejected").alias("rejets"), F.sum("nb_denouees").alias("denouees")) \
     .withColumn("taux_rejet_moyen", F.round(F.col("rejets") / F.col("denouees"), 4)) \
     .orderBy(F.desc("taux_rejet_moyen")).show()

# %% [markdown]
# ### Fenêtre de session par appareil (5 minutes d'inactivité)
# Une session n'est émise qu'une fois fermée : 5 minutes sans événement, puis le temps que le
# watermark dépasse sa fin.

# %%
sessions = spark.read.format("delta").load(GOLD_SESSIONS).cache()
n_sessions = sessions.count()
print(f"Sessions fermées : {n_sessions}")
sessions.orderBy(F.desc("nb_transactions")).show(8, truncate=False)
sessions.select(F.round(F.avg("duree_session_s"), 1).alias("duree_moyenne_s"),
                F.max("duree_session_s").alias("duree_max_s"),
                F.round(F.avg("nb_transactions"), 2).alias("transactions_par_session"),
                F.max("nb_transactions").alias("transactions_max")).show()
bilan["gold"] = {"kpi_lignes": kpi.count(), "rejet_lignes": rejet.count(), "sessions": n_sessions}

# %% [markdown]
# ## 3. Sink Gold en Delta Lake : historique de la table
# Les KPI sont écrits par `MERGE` (un « upsert » par micro-batch, sur la clé ville + fenêtre).
# `DESCRIBE HISTORY` montre une version par micro-batch.

# %%
Code(inspect.getsource(pipeline.upsert_delta), language="python")

# %%
historique = spark.sql(f"DESCRIBE HISTORY delta.`{GOLD_KPI}`").cache()
print(f"Versions de la table : {historique.count()}")
historique.groupBy("operation").count().show()
vue_historique = historique.select(
    "version", "timestamp", "operation",
    F.col("operationMetrics")["numTargetRowsInserted"].alias("lignes_inserees"),
    F.col("operationMetrics")["numTargetRowsUpdated"].alias("lignes_mises_a_jour"),
    F.col("operationMetrics")["numSourceRows"].alias("lignes_du_micro_batch"),
    F.col("operationMetrics")["executionTimeMs"].alias("duree_ms"))
print("Premières versions :")
vue_historique.orderBy("version").show(4, truncate=False)
print("Dernières versions :")
vue_historique.orderBy(F.desc("version")).show(8, truncate=False)
(RESULTS / "partie5_describe_history.txt").write_text(
    vue_historique.orderBy(F.desc("version"))._jdf.showString(12, 0, False), encoding="utf-8")

# %%
# Voyage dans le temps : la table telle qu'elle était quelques versions après sa création
derniere = historique.agg(F.max("version")).first()[0]
for version_delta in sorted({1, derniere // 2, derniere}):
    ancienne = spark.read.format("delta").option("versionAsOf", version_delta).load(GOLD_KPI)
    print(f"version {version_delta:>4} : {ancienne.count():>4} lignes, "
          f"{ancienne.agg(F.sum('nb_evenements')).first()[0]} événements agrégés")
spark.sql(f"DESCRIBE DETAIL delta.`{GOLD_KPI}`").select("format", "numFiles", "sizeInBytes").show()

# %%
# Le sink Delta natif (sessions, mode append) : chaque version porte l'identifiant de la requête et du micro-batch
spark.sql(f"DESCRIBE HISTORY delta.`{GOLD_SESSIONS}`").select(
    "version", "timestamp", "operation",
    F.col("operationParameters")["queryId"].alias("queryId"),
    F.col("operationParameters")["epochId"].alias("epochId"),
    F.col("operationMetrics")["numOutputRows"].alias("lignes")).orderBy(F.desc("version")).show(5, truncate=False)
bilan["delta"] = {"versions_kpi": int(derniere) + 1,
                  "operations": {r["operation"]: r["count"] for r in historique.groupBy("operation").count().collect()}}

# %% [markdown]
# ### Cohérence Gold / Silver
# On recalcule en batch les mêmes KPI à partir de Silver et on compare à la table Gold alimentée
# en continu. Les deux requêtes ont chacune leur watermark : un événement très en retard peut être
# accepté par l'une et ignoré par l'autre, d'où un écart possible de quelques unités.

# %%
recalcul = pipeline.kpi_tumbling(silver).withColumnRenamed("nb_evenements", "nb_evenements_silver")
comparaison = (kpi.join(recalcul.select("city", "window_start", "nb_evenements_silver"), ["city", "window_start"], "full_outer")
               .withColumn("ecart", F.coalesce("nb_evenements", F.lit(0)) - F.coalesce("nb_evenements_silver", F.lit(0))))
resume = comparaison.agg(F.count("*").alias("fenetres"),
                         F.sum(F.when(F.col("ecart") == 0, 1).otherwise(0)).alias("identiques"),
                         F.sum(F.abs("ecart")).alias("ecart_total_evenements"),
                         F.sum("nb_evenements").alias("evenements_gold"),
                         F.sum("nb_evenements_silver").alias("evenements_silver")).first().asDict()
bilan["coherence_gold_silver"] = resume
print(resume)

# %% [markdown]
# **D'où viennent ces écarts ?** On refait le calcul exact en batch à partir de Bronze (tous les
# messages, dédoublonnage exact sur `(tx_id, status)`) et on compare aux deux tables alimentées en
# continu. Une requête n'écarte un événement que si son `event_time` est déjà passé sous le
# watermark quand il arrive, c'est-à-dire s'il a environ 10 minutes de retard ou plus : fenêtre par
# fenêtre, Silver et Gold ne peuvent donc s'écarter de la référence que du nombre d'événements
# très en retard.

# %%
sc.setJobGroup("p5-ecarts", "P5 Référence exacte depuis Bronze et écarts dus au watermark")
messages = (spark.read.json(BRONZE_RAW, schema="value STRING, `partition` INT, `offset` BIGINT, kafka_timestamp TIMESTAMP")
            .withColumn("tx", F.from_json("value", commun.SCHEMA_TX)).select("tx.*", "kafka_timestamp"))
premiere_arrivee = Window.partitionBy("tx_id", "status").orderBy("kafka_timestamp")
reference = (messages.filter(commun.est_valide())
             .withColumn("rang", F.row_number().over(premiere_arrivee)).filter("rang = 1").drop("rang")
             .withColumn("retard_min", (F.col("kafka_timestamp").cast("double") - F.col("event_time").cast("double")) / 60)
             .cache())
cles_silver = silver.select("tx_id", "status")
absents = reference.join(cles_silver, ["tx_id", "status"], "left_anti")
ecarts = absents.agg(F.count("*").alias("absents_de_silver"),
                     F.round(F.min("retard_min"), 2).alias("retard_minimal_min"),
                     F.round(F.expr("percentile_approx(retard_min, 0.5)"), 2).alias("retard_median_min"),
                     F.round(F.max("retard_min"), 2).alias("retard_maximal_min")).first().asDict()
ecarts["evenements_de_reference"] = reference.count()
ecarts["en_retard_de_plus_de_10_min"] = reference.filter("retard_min > 10").count()
ecarts["dont_gardes_par_silver"] = reference.filter("retard_min > 10").join(cles_silver, ["tx_id", "status"], "left_semi").count()
print(f"Référence exacte : {ecarts['evenements_de_reference']} événements distincts valides | "
      f"{ecarts['en_retard_de_plus_de_10_min']} arrivés plus de 10 min après leur event_time, "
      f"dont {ecarts['dont_gardes_par_silver']} tout de même gardés par Silver")
print(f"Absents de Silver : {ecarts['absents_de_silver']} | retard à l'arrivée : minimum {ecarts['retard_minimal_min']} min, "
      f"médiane {ecarts['retard_median_min']} min, maximum {ecarts['retard_maximal_min']} min")

# Fenêtre par fenêtre : référence exacte, Gold (flux), Silver (flux) et événements très en retard.
# Borne prise à 9 minutes et non 10 : le watermark appliqué est celui du micro-batch précédent et,
# pendant un rattrapage, les trois partitions n'avancent pas exactement au même rythme.
fenetre = F.window("event_time", "10 minutes").getField("start").alias("window_start")
tardifs = reference.filter("retard_min > 9").groupBy(fenetre, "city").agg(F.count("*").alias("tardifs"))
vue = (pipeline.kpi_tumbling(reference).select("city", "window_start", F.col("nb_evenements").alias("exact"))
       .join(tardifs, ["city", "window_start"], "left")
       .join(kpi.select("city", "window_start", F.col("nb_evenements").alias("gold")), ["city", "window_start"], "full_outer")
       .join(recalcul.select("city", "window_start", F.col("nb_evenements_silver").alias("silver")),
             ["city", "window_start"], "full_outer")
       .fillna(0, ["exact", "tardifs", "gold", "silver"]).cache())


def hors_bornes(colonne):
    """Fenêtres où la table dépasse la référence, ou s'en écarte de plus que les événements très en retard."""
    return F.sum(F.when((F.col(colonne) > F.col("exact")) | (F.col("exact") - F.col(colonne) > F.col("tardifs")), 1)
                 .otherwise(0))


synthese = vue.agg(F.count("*").alias("fenetres"), F.sum("exact").alias("exact"), F.sum("gold").alias("gold"),
                   F.sum("silver").alias("silver"), F.sum("tardifs").alias("tardifs"),
                   hors_bornes("gold").alias("fenetres_gold_hors_bornes"),
                   hors_bornes("silver").alias("fenetres_silver_hors_bornes")).first().asDict()
ecarts.update({"evenements_exact": synthese["exact"], "evenements_gold": synthese["gold"],
               "evenements_silver": synthese["silver"],
               "fenetres_gold_hors_bornes": synthese["fenetres_gold_hors_bornes"],
               "fenetres_silver_hors_bornes": synthese["fenetres_silver_hors_bornes"]})
bilan["ecarts_watermark"] = ecarts
print(f"Événements par fenêtre — référence : {synthese['exact']} | Gold : {synthese['gold']} "
      f"(−{synthese['exact'] - synthese['gold']}) | Silver : {synthese['silver']} (−{synthese['exact'] - synthese['silver']})")
print(f"Fenêtres où l'écart dépasse le nombre d'événements en retard de plus de 9 min — Gold : "
      f"{synthese['fenetres_gold_hors_bornes']}, Silver : {synthese['fenetres_silver_hors_bornes']} (sur {synthese['fenetres']})")
vue.filter("gold <> silver").orderBy("window_start", "city").show(12, truncate=False)

# %% [markdown]
# ## 4. Offsets, checkpoints et consumer groups
# Spark ne s'appuie pas sur les offsets validés dans Kafka : pour chaque micro-batch, il écrit la
# plage d'offsets à traiter dans `checkpoints/<requête>/offsets/<n>` **avant** de traiter, puis un
# fichier `commits/<n>` **après** l'écriture. C'est ce journal qui fait foi au redémarrage.

# %%
etats = {r: controle_reprise.etat_checkpoint(spark, r) for r in controle_reprise.REQUETES}
vue_checkpoints = pd.DataFrame([
    {"requête": r, "dernier batch planifié (offsets/)": e["dernier_batch_planifie"],
     "dernier batch validé (commits/)": e["dernier_batch_valide"],
     "offsets validés par partition": e.get("offsets_valides"),
     "messages validés": e.get("messages_valides")} for r, e in etats.items() if e])
vue_checkpoints

# %%
# Contenu brut du dernier fichier d'offsets de la requête Silver
dernier = etats["silver_transactions_clean"]["dernier_batch_planifie"]
print(f"lake/checkpoints/silver_transactions_clean/offsets/{dernier} :")
for ligne in spark.read.text(f"{CHECKPOINTS}/silver_transactions_clean/offsets/{dernier}").collect():
    print("  ", ligne.value[:150])

# %%
# Comparaison avec Kafka (offsets de fin du topic, lus en batch)
fin_kafka = {r["partition"]: r["fin"] for r in (
    spark.read.format("kafka").option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP).option("subscribe", TOPIC)
    .option("startingOffsets", "earliest").option("endingOffsets", "latest").load()
    .groupBy("partition").agg((F.max("offset") + 1).alias("fin")).collect())}
valides = etats["silver_transactions_clean"]["offsets_valides"]
pd.DataFrame([{"partition": p, "offset de fin Kafka": fin_kafka[p], "offset validé par le checkpoint Silver": valides[p],
               "retard (messages)": fin_kafka[p] - valides[p]} for p in sorted(fin_kafka)])

# %% [markdown]
# `kafka-consumer-groups.sh --describe` ne connaît que les offsets **validés dans Kafka**. Spark
# n'en valide aucun (ses consommateurs sont assignés manuellement, sans groupe). Pour que le retard
# du pipeline reste visible avec l'outil standard, un `StreamingQueryListener` publie, après chaque
# micro-batch, les offsets du checkpoint dans un groupe `sahlpay-<requête>` — uniquement pour la
# supervision. Les deux vues concordent : c'est ce que montre le journal de la démonstration.

# %% [markdown]
# ## 5. Arrêt puis reprise : le pipeline repart au bon offset
# `scripts/demo_reprise.sh` arrête le service `pipeline`, laisse le générateur publier au moins
# 2 minutes, puis le relance. Journal complet de la démonstration :

# %%
print((RESULTS / "partie5_reprise.log").read_text(encoding="utf-8"))

# %%
# Journal du pipeline, complété par celui de la Partie 4 : le script de la Partie 4 fait avancer la
# même requête Bronze (même checkpoint) quand le pipeline est à l'arrêt.
journal = [json.loads(l) for fichier in ["partie4_progress.jsonl", "partie5_progress.jsonl"]
           for l in (RESULTATS / fichier).read_text(encoding="utf-8").splitlines() if l]
journal = [l for l in journal if l.get("name") in controle_reprise.REQUETES]


def ligne(l: dict) -> dict:
    source = l["sources"][0]
    debut = (source.get("startOffset") or {}).get(TOPIC)
    fin = (source.get("endOffset") or {}).get(TOPIC)
    return {"requete": l["name"], "run": l["runId"], "batch": l["batchId"],
            "horodatage": pd.to_datetime(l["timestamp"]), "lignes_lues": l["numInputRows"],
            "debit_traitement": l.get("processedRowsPerSecond"),
            "duree_ms": l["durationMs"].get("triggerExecution"),
            "watermark": l.get("eventTime", {}).get("watermark"),
            "debut": debut, "fin": fin,
            "hors_watermark": sum(o.get("numRowsDroppedByWatermark", 0) for o in l.get("stateOperators", [])),
            "lignes_etat": sum(o.get("numRowsTotal", 0) for o in l.get("stateOperators", []))}


lots = pd.DataFrame([ligne(l) for l in journal if "batchId" in l and l["numInputRows"] > 0]) \
    .sort_values(["requete", "batch", "horodatage"]).reset_index(drop=True)
demarrages = pd.DataFrame([l for l in journal if l.get("evenement") == "demarrage"])
n_lancements = int((demarrages.name == "silver_transactions_clean").sum())
print(f"{len(lots)} micro-batches journalisés | lancements du pipeline : {n_lancements}")

def offsets_checkpoint(requete: str, numero: int) -> dict:
    """Offsets de fin du micro-batch `numero`, lus dans le checkpoint (fichier offsets/<numero>)."""
    lignes = [r.value for r in spark.read.text(f"{CHECKPOINTS}/{requete}/offsets/{numero}").collect()]
    return json.loads(next(l for l in lignes if l.startswith('{"' + TOPIC + '"')))[TOPIC]


# Continuité des offsets : chaque micro-batch commence exactement là où le précédent s'est arrêté,
# y compris d'un lancement à l'autre (après chaque arrêt). Si le journal a une lacune (micro-batches
# exécutés mais non journalisés), c'est le checkpoint qui fait foi : on y relit les offsets manquants.
continuite = []
for requete, groupe in lots.groupby("requete"):
    groupe = groupe.drop_duplicates("batch", keep="last")
    precedent, batch_precedent, ruptures, absents_journal, hors_journal, raccords = None, None, 0, [], 0, 0
    for l in groupe.itertuples():
        if precedent is not None and l.debut is not None and l.debut != precedent:
            ruptures += 1
            manquants = list(range(batch_precedent + 1, l.batch))
            absents_journal += manquants
            if manquants and offsets_checkpoint(requete, l.batch - 1) == l.debut:
                raccords += 1                # le checkpoint relie bien les deux micro-batches journalisés
                hors_journal += sum(l.debut.values()) - sum(precedent.values())
        precedent, batch_precedent = l.fin, l.batch
    continuite.append({"requête": requete, "micro-batches": len(groupe), "lancements": groupe.run.nunique(),
                       "ruptures d'offsets": ruptures,
                       "micro-batches absents du journal": absents_journal,
                       "ruptures raccordées par le checkpoint": raccords,
                       "messages lus": int(groupe.lignes_lues.sum()),
                       "messages hors journal": int(hors_journal),
                       "offsets de fin": json.dumps(precedent, sort_keys=True)})
bilan["continuite_offsets"] = continuite
pd.DataFrame(continuite)

# %% [markdown]
# **Lecture.** Une « rupture » signifie que le journal ne contient pas tous les micro-batches, pas
# que des messages ont été sautés. C'est le cas une fois pour la requête Bronze : le PC s'est
# éteint brutalement à 11 h 30 (UTC) pendant un lancement de la Partie 4, qui fait avancer la même
# requête Bronze. Les deux micro-batches de ce lancement sont bien validés dans le checkpoint
# (`offsets/` et `commits/`, écrits de façon synchrone dans MinIO), mais leurs lignes de journal
# n'avaient pas encore atteint le disque de l'hôte. Le checkpoint raccorde exactement les deux bords
# de la lacune, et le contrôle final ci-dessous retrouve dans Bronze autant de couples
# `(partition, offset)` distincts que de messages publiés dans Kafka.

# %%
# Autour de la reprise : dernier micro-batch avant l'arrêt, premiers après le redémarrage (requête Silver)
silver_lots = lots[lots.requete == "silver_transactions_clean"].drop_duplicates("batch", keep="last").sort_values("batch")
runs = list(dict.fromkeys(silver_lots.run))
normal = silver_lots.lignes_lues.median()
bilan["reprises"] = []
for numero, (run_avant, run_apres) in enumerate(zip(runs, runs[1:]), start=1):
    avant = silver_lots[silver_lots.run == run_avant].tail(2)
    apres = silver_lots[silver_lots.run == run_apres].head(4)
    arret_s = (apres.horodatage.iloc[0] - avant.horodatage.iloc[-1]).total_seconds()
    rattrapage = apres[apres.lignes_lues > 1.5 * normal]
    bilan["reprises"].append({
        "reprise": numero, "interruption_s": arret_s,
        "dernier_batch_avant": int(avant.batch.iloc[-1]), "offsets_avant": avant.fin.iloc[-1],
        "premier_batch_apres": int(apres.batch.iloc[0]), "offsets_de_depart_apres": apres.debut.iloc[0],
        "reprise_au_bon_offset": apres.debut.iloc[0] == avant.fin.iloc[-1],
        "lignes_rattrapees": int(rattrapage.lignes_lues.sum()),
        "micro_batches_de_rattrapage": int(len(rattrapage)),
        "debit_rattrapage_lignes_s": float(rattrapage.debit_traitement.max()) if len(rattrapage) else None})
    print(f"Reprise n° {numero} : {arret_s:.0f} s entre deux micro-batches — reprise au bon offset : "
          f"{apres.debut.iloc[0] == avant.fin.iloc[-1]} — {int(rattrapage.lignes_lues.sum())} lignes rattrapées "
          f"en {len(rattrapage)} micro-batch(es)")
    display(pd.concat([avant, apres])[["run", "batch", "horodatage", "lignes_lues", "duree_ms", "debut", "fin"]])
if bilan["reprises"]:
    bilan["reprise"] = bilan["reprises"][0]              # la démonstration de 2 minutes (scripts/demo_reprise.sh)

# %% [markdown]
# ### Comptages avant et après le redémarrage : ni perte, ni doublon

# %%
def charger(etiquette):
    chemin = RESULTATS / f"controle_{etiquette}.json"
    return json.loads(chemin.read_text(encoding="utf-8")) if chemin.exists() else None


controles = {e: charger(e) for e in ["avant_arret", "final"]}
lignes = []
for etiquette, c in controles.items():
    if c:
        lignes.append({
            "contrôle": etiquette, "heure (UTC)": c["horodatage_utc"][11:19],
            "messages Kafka": c["kafka"]["messages"],
            "messages validés (checkpoint Bronze)": c["bronze"]["messages_valides_par_le_checkpoint"],
            "lignes Bronze": c["bronze"]["lignes"],
            "(partition, offset) distincts": c["bronze"]["couples_partition_offset_distincts"],
            "Bronze sans perte ni doublon": c["bronze"]["sans_perte_ni_doublon"],
            "lignes Silver": c["silver"]["lignes"],
            "(tx_id, status) distincts": c["silver"]["couples_tx_id_status_distincts"],
            "Silver sans doublon": c["silver"]["sans_doublon"],
            "doublons écartés": c["silver"]["doublons_ecartes"],
            "hors watermark": c["silver"]["absents_de_silver_car_hors_watermark"],
            "lignes Gold KPI": c.get("gold_kpi_city_10min", {}).get("lignes"),
            "version Delta": c.get("gold_kpi_city_10min", {}).get("version_delta")})
bilan["controles"] = lignes
pd.DataFrame(lignes).set_index("contrôle").T

# %% [markdown]
# ## 6. Mesures : débit, latence, temps de requêtes

# %%
def centile(serie, q):
    return float(serie.quantile(q))


mesures = []
for requete, groupe in lots.groupby("requete"):
    regime = groupe[groupe.lignes_lues <= 3 * groupe.lignes_lues.median()]       # hors rattrapages
    mesures.append({"requête": requete, "micro-batches": len(groupe),
                    "lignes par micro-batch (médiane)": int(regime.lignes_lues.median()),
                    "durée médiane (s)": round(centile(regime.duree_ms, 0.5) / 1000, 2),
                    "durée p95 (s)": round(centile(regime.duree_ms, 0.95) / 1000, 2),
                    "débit de traitement max (lignes/s)": round(groupe.debit_traitement.max(), 0),
                    "lignes hors watermark (cumul)": int(groupe.hors_watermark.sum()),
                    "lignes d'état (dernier batch)": int(groupe.sort_values('batch').lignes_etat.iloc[-1])})
bilan["mesures_requetes"] = mesures
pd.DataFrame(mesures)

# %%
# Latence : attente d'un événement entre son arrivée dans Kafka et le début du micro-batch qui le traite,
# à laquelle s'ajoute la durée du micro-batch.
attente = silver.select((F.col("traite_le").cast("double") - F.col("kafka_timestamp").cast("double")).alias("s")).cache()
# Régime établi : l'événement est pris par le micro-batch suivant (déclenchement toutes les 30 s).
# Les événements publiés pendant un arrêt du pipeline attendent, eux, jusqu'au redémarrage.
SEUIL_RATTRAPAGE_S = 90
etabli = attente.filter(F.col("s") < SEUIL_RATTRAPAGE_S)
q50, q95, q99 = etabli.approxQuantile("s", [0.5, 0.95, 0.99], 0.001)
n_rattrapes = attente.filter(F.col("s") >= SEUIL_RATTRAPAGE_S).count()
attente_max = attente.agg(F.max("s")).first()[0]
duree_silver = lots[lots.requete == "silver_transactions_clean"]
duree = duree_silver[duree_silver.lignes_lues <= 3 * duree_silver.lignes_lues.median()].duree_ms / 1000
retard_source = silver.select((F.col("kafka_timestamp").cast("double") - F.col("event_time").cast("double")).alias("s"))
part_retard = retard_source.filter("s > 60").count() / n_silver
bilan["latence_silver_s"] = {"attente_p50": round(q50, 1), "attente_p95": round(q95, 1), "attente_p99": round(q99, 1),
                             "micro_batch_p50": round(centile(duree, 0.5), 1), "micro_batch_p95": round(centile(duree, 0.95), 1),
                             "bout_en_bout_p50": round(q50 + centile(duree, 0.5), 1),
                             "bout_en_bout_p95": round(q95 + centile(duree, 0.95), 1),
                             "evenements_traites_en_rattrapage": n_rattrapes,
                             "part_en_rattrapage": round(n_rattrapes / n_silver, 4),
                             "attente_max_apres_arret": round(attente_max, 1)}
bilan["part_evenements_en_retard_silver"] = round(part_retard, 4)
print(json.dumps(bilan["latence_silver_s"], indent=2))
print(f"Événements Silver arrivés avec plus d'une minute de retard : {100 * part_retard:.1f} %")

# %%
# Temps de requêtes : la même question posée à Silver (Parquet) et à Gold (Delta, pré-agrégé)
def mediane_s(action, essais=3):
    temps = []
    for _ in range(essais):
        t0 = time.perf_counter()
        action()
        temps.append(time.perf_counter() - t0)
    return round(statistics.median(temps), 2)


sc.setJobGroup("p5-temps-requetes", "P5 Temps de requêtes Silver / Gold")
silver_froid = spark.read.parquet(SILVER_CLEAN)
kpi_froid = spark.read.format("delta").load(GOLD_KPI)
requetes = {
    "Silver : montant encaissé par ville (toutes partitions)":
        lambda: silver_froid.filter("status = 'COMPLETED'").groupBy("city").agg(F.sum("amount_mad")).collect(),
    "Silver : montant encaissé à Casablanca (élagage de partitions)":
        lambda: silver_froid.filter("city = 'Casablanca' AND status = 'COMPLETED'").agg(F.sum("amount_mad")).collect(),
    "Gold : montant encaissé par ville (KPI pré-agrégés)":
        lambda: kpi_froid.groupBy("city").agg(F.sum("montant_total_mad")).collect(),
    "Gold : Casablanca, dernière fenêtre":
        lambda: kpi_froid.filter("city = 'Casablanca'").orderBy(F.desc("window_start")).limit(1).collect(),
}
temps_requetes = pd.DataFrame([{"requête": nom, "temps médian (s)": mediane_s(action)} for nom, action in requetes.items()])
bilan["temps_requetes"] = temps_requetes.to_dict("records")
temps_requetes

# %%
(RESULTS / "partie5_pipeline.json").write_text(json.dumps(bilan, indent=2, ensure_ascii=False, default=str) + "\n",
                                                encoding="utf-8")
print("Bilan écrit dans results/partie5_pipeline.json")
spark.stop()
