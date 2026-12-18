# %% [markdown]
# # Partie 6 — Analyse de graphes avec GraphX et GraphFrames
#
# **Projet SahlPay — Jalon 2.** À partir de la couche Silver produite par le pipeline temps réel,
# on construit le graphe **comptes – appareils – bénéficiaires** et on l'analyse deux fois :
#
# | Outil | API | Ce qu'on en tire |
# |---|---|---|
# | **GraphFrames** | DataFrames, PySpark | motifs (`find`), degrés, messages agrégés |
# | **GraphX** | RDD, Scala | `degrees`, `connectedComponents`, `pageRank` sur le graphe des transferts |
#
# Une structure inhabituelle est un **signal à examiner**, jamais une preuve de fraude : la
# dernière section mesure d'ailleurs ce que nos seuils retrouvent des scénarios injectés par
# `producer.py`, et combien de comptes ordinaires ils signaleraient à tort.

# %%
import glob
import json
import os
import subprocess
import time
from importlib.metadata import version
from pathlib import Path

import pandas as pd
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

from graphframes import GraphFrame
from graphframes.lib import AggregateMessages as AM

SILVER = "s3a://lake/silver/transactions_clean"
MERCHANTS = "s3a://lake/bronze/merchants/merchants.json"
GRAPHE = "s3a://lake/silver/graph"                      # tables du graphe (sommets, arêtes)
GRAPHX = "s3a://lake/gold/graphx_wallet_metrics"        # métriques calculées par GraphX (Scala)
GOLD_GRAPHES = "s3a://lake/gold/graph_analysis"         # indicateurs et motifs, par type d'anomalie
RESULTS = Path("/opt/workspace/results")
CAPTURES = Path("/opt/workspace/rapport/captures")
VERITE = Path("/opt/workspace/data/injected_scenarios_kafka.json")


def creer_session() -> SparkSession:
    return (SparkSession.builder
            .appName("SahlPay-P6-Graphes")
            .master(os.environ.get("SPARK_MASTER", "spark://spark-master:7077"))
            .config("spark.driver.host", "jupyter")
            .config("spark.driver.bindAddress", "0.0.0.0")
            .getOrCreate())


def chrono(mesures: dict, libelle: str, action):
    """Exécute `action()` et mémorise sa durée en secondes."""
    t0 = time.perf_counter()
    resultat = action()
    mesures[libelle] = round(time.perf_counter() - t0, 2)
    return resultat


spark = creer_session()
sc = spark.sparkContext
durees_gf: dict = {}
bilan: dict = {}

versions = {
    "Spark": spark.version,
    "Scala": sc._jvm.scala.util.Properties.versionNumberString(),
    "GraphFrames (jar)": Path(glob.glob("/opt/spark/jars/graphframes*.jar")[0]).name,
    "graphframes-py": version("graphframes-py"),
    "GraphX": Path(glob.glob("/opt/spark/jars/spark-graphx*.jar")[0]).name,
}
bilan["versions"] = versions
pd.DataFrame(versions.items(), columns=["composant", "version"])

# %% [markdown]
# **Compatibilité des versions.** GraphFrames est publié par version de Spark *et* de Scala :
# l'artefact `io.graphframes:graphframes-spark3_2.12:0.9.3` vise Spark 3.5.x compilé en Scala 2.12,
# c'est-à-dire exactement notre image (Spark 3.5.10, Scala 2.12.18). Un jar `spark4_2.13` ou une
# version de Scala différente échouerait au chargement des classes. Le jar est ajouté une fois
# pour toutes dans `/opt/spark/jars` de l'image commune (driver et executors), avec l'enveloppe
# Python `graphframes-py` de même version ; sans reconstruire l'image, l'équivalent serait
# `--packages io.graphframes:graphframes-spark3_2.12:0.9.3`. GraphX, lui, fait partie de la
# distribution Spark : aucun ajout.

# %% [markdown]
# ## 1. Préparer les données à partir de la couche Silver
# Silver contient un événement par changement d'état, déjà dédoublonné. On en tire :
#
# - trois familles de **sommets** — `wallet` (comptes), `device` (appareils), `merchant` (commerçants) ;
#   les identifiants métier `W-…`, `D-…`, `M-…` sont stables et ne se chevauchent pas ;
# - trois **relations** agrégées, avec le nombre et le montant total des transactions :
#   `USES_DEVICE` (compte → appareil), `PAYS` (compte → commerçant, paiements aboutis) et
#   `TRANSFERS_TO` (compte → compte, virements aboutis).

# %%
silver = spark.read.parquet(SILVER).cache()
sc.setJobGroup("p6-silver", "P6 Lecture de la couche Silver")
print(f"Événements Silver : {silver.count()} | transactions : {silver.select('tx_id').distinct().count()}")
silver.groupBy("type", "status").count().orderBy("type", "status").show()

# %%
est_abouti = F.col("status") == "COMPLETED"

# USES_DEVICE : toute transaction initiée par un compte depuis un appareil
utilise = (silver.groupBy(F.col("payer_wallet").alias("src"), F.col("device_id").alias("dst"))
           .agg(F.countDistinct("tx_id").alias("nb_transactions"),
                F.round(F.sum(F.when(est_abouti, F.col("amount_mad")).otherwise(F.lit(0.0))), 2)
                 .alias("montant_total_mad"),
                F.min("event_time").alias("premiere"), F.max("event_time").alias("derniere"))
           .withColumn("relationship", F.lit("USES_DEVICE")))


def relation(evenements, nom):
    """Arêtes compte -> bénéficiaire : une ligne par couple, nombre et montant des transactions."""
    return (evenements.groupBy(F.col("payer_wallet").alias("src"), F.col("payee_id").alias("dst"))
            .agg(F.count("*").alias("nb_transactions"),
                 F.round(F.sum("amount_mad"), 2).alias("montant_total_mad"),
                 F.min("event_time").alias("premiere"), F.max("event_time").alias("derniere"))
            .withColumn("relationship", F.lit(nom)))


paie = relation(silver.filter(est_abouti & (F.col("type") == "P2M")), "PAYS")
transfere = relation(silver.filter(est_abouti & (F.col("type") == "P2P")), "TRANSFERS_TO")

COLONNES_ARETES = ["src", "dst", "relationship", "nb_transactions", "montant_total_mad", "premiere", "derniere"]
aretes_brutes = (utilise.select(COLONNES_ARETES)
                 .unionByName(paie.select(COLONNES_ARETES))
                 .unionByName(transfere.select(COLONNES_ARETES)))

# %%
schema_merchants = StructType([
    StructField("merchant_id", StringType()), StructField("name", StringType()),
    StructField("city", StringType()), StructField("category", StringType()),
    StructField("latitude", DoubleType()), StructField("longitude", DoubleType()),
])
referentiel = spark.read.schema(schema_merchants).json(MERCHANTS)


def sommets_de(ids, type_sommet):
    return ids.distinct().select("id", F.lit(type_sommet).alias("type"), F.col("id").alias("libelle"),
                                 F.lit(None).cast("string").alias("categorie"),
                                 F.lit(None).cast("string").alias("ville"))


wallets = sommets_de(
    silver.select(F.col("payer_wallet").alias("id"))
    .union(silver.filter(F.col("type") == "P2P").select(F.col("payee_id").alias("id"))), "wallet")
devices = sommets_de(silver.select(F.col("device_id").alias("id")), "device")
# un commerçant n'est un sommet que s'il est connu du référentiel
merchants = (silver.filter(F.col("type") == "P2M").select(F.col("payee_id").alias("id")).distinct()
             .join(referentiel.select(F.col("merchant_id").alias("id"), F.col("name").alias("libelle"),
                                      F.col("category").alias("categorie"), F.col("city").alias("ville")),
                   "id", "inner")
             .select("id", F.lit("merchant").alias("type"), "libelle", "categorie", "ville"))
sommets_bruts = wallets.unionByName(devices).unionByName(merchants)

# Exclusion des arêtes orphelines : les deux extrémités doivent exister parmi les sommets
ids = sommets_bruts.select("id")
aretes_valides = (aretes_brutes
                  .join(ids.withColumnRenamed("id", "src"), "src", "left_semi")
                  .join(ids.withColumnRenamed("id", "dst"), "dst", "left_semi"))

sc.setJobGroup("p6-export", "P6 Export Parquet des sommets et des arêtes")
sommets_bruts.coalesce(1).write.mode("overwrite").parquet(f"{GRAPHE}/vertices")
aretes_valides.select(COLONNES_ARETES).coalesce(1).write.mode("overwrite").parquet(f"{GRAPHE}/edges")
n_brutes = aretes_brutes.count()

v = spark.read.parquet(f"{GRAPHE}/vertices").cache()
e = spark.read.parquet(f"{GRAPHE}/edges").cache()
print(f"Sommets : {v.count()} (identifiants uniques : {v.select('id').distinct().count()})")
print(f"Arêtes  : {e.count()} conservées sur {n_brutes} — arêtes orphelines exclues : {n_brutes - e.count()}")
v.printSchema()
e.printSchema()

# %% [markdown]
# ## 2. GraphFrames : charger le graphe et le contrôler
# Un `GraphFrame` n'est rien d'autre que deux DataFrames : les sommets (colonne `id`) et les
# arêtes (colonnes `src`, `dst`). Tout le reste (type, montants, dates) reste requêtable.

# %%
g = GraphFrame(v, e)

sc.setJobGroup("p6-controles", "P6 Contrôles du graphe")
par_type = g.vertices.groupBy("type").count().orderBy("type").toPandas()
par_relation = (g.edges.groupBy("relationship")
                .agg(F.count("*").alias("aretes"), F.sum("nb_transactions").alias("transactions"),
                     F.round(F.sum("montant_total_mad"), 2).alias("montant_total_mad"))
                .orderBy("relationship").toPandas())
orphelines_src = g.edges.join(g.vertices, g.edges.src == g.vertices.id, "left_anti").count()
orphelines_dst = g.edges.join(g.vertices, g.edges.dst == g.vertices.id, "left_anti").count()
print(f"Arêtes dont la source est absente des sommets : {orphelines_src} | la destination : {orphelines_dst}")
bilan["graphe"] = {"sommets": int(v.count()), "aretes": int(e.count()),
                   "sommets_par_type": dict(zip(par_type["type"], par_type["count"].astype(int))),
                   "aretes_par_relation": par_relation.to_dict("records"),
                   "aretes_orphelines_exclues": int(n_brutes - e.count()),
                   "aretes_orphelines_restantes": int(orphelines_src + orphelines_dst)}
display(par_type, par_relation)

# %% [markdown]
# ## 3. Motifs avec `find()`
# ### 3.1 Appareils partagés par plusieurs comptes — `(a)-[]->(d); (b)-[]->(d)`
# Deux comptes distincts qui pointent vers le même appareil. Chaque paire sort une seule fois
# grâce au filtre `a.id < b.id` ; on regroupe ensuite par appareil.

# %%
g_appareils = GraphFrame(v, e.filter(F.col("relationship") == "USES_DEVICE"))

sc.setJobGroup("p6-motif-appareils", "P6 Motif : appareils partagés")
paires = g_appareils.find("(a)-[e1]->(d); (b)-[e2]->(d)").filter("a.id < b.id")
appareils_partages = chrono(durees_gf, "motif appareils partagés", lambda: (
    paires.select(F.col("d.id").alias("device_id"), F.explode(F.array("a.id", "b.id")).alias("compte"))
    .groupBy("device_id")
    .agg(F.countDistinct("compte").alias("nb_comptes"), F.sort_array(F.collect_set("compte")).alias("comptes"))
    .orderBy(F.desc("nb_comptes")).toPandas()))
print(f"Paires de comptes partageant un appareil : {paires.count()} | appareils concernés : {len(appareils_partages)}")
paires.select(F.col("a.id").alias("compte_a"), F.col("b.id").alias("compte_b"), F.col("d.id").alias("appareil"),
              F.col("e1.nb_transactions").alias("tx_a"), F.col("e2.nb_transactions").alias("tx_b")).show(5, False)
appareils_partages

# %% [markdown]
# ### 3.2 Transferts circulaires — `(a)-[]->(b); (b)-[]->(c); (c)-[]->(a)`
# Sur le sous-graphe des virements. Un même cycle serait trouvé trois fois (une par point de
# départ) : on ne garde que la rotation qui commence par le plus petit identifiant.

# %%
g_transferts = GraphFrame(v.filter(F.col("type") == "wallet"), e.filter(F.col("relationship") == "TRANSFERS_TO"))

sc.setJobGroup("p6-motif-cycles", "P6 Motif : transferts circulaires")
cycles = chrono(durees_gf, "motif transferts circulaires", lambda: (
    g_transferts.find("(a)-[ab]->(b); (b)-[bc]->(c); (c)-[ca]->(a)")
    .filter("a.id < b.id AND a.id < c.id")
    .select(F.col("a.id").alias("compte_a"), F.col("b.id").alias("compte_b"), F.col("c.id").alias("compte_c"),
            F.least("ab.nb_transactions", "bc.nb_transactions", "ca.nb_transactions").alias("nb_tours"),
            (F.col("ab.nb_transactions") + F.col("bc.nb_transactions") + F.col("ca.nb_transactions"))
            .alias("nb_virements"),
            F.round(F.col("ab.montant_total_mad") + F.col("bc.montant_total_mad") + F.col("ca.montant_total_mad"), 2)
            .alias("montant_total_mad"))
    .orderBy(F.desc("nb_tours"), F.desc("montant_total_mad")).toPandas()))
print(f"Cycles A -> B -> C -> A : {len(cycles)}")
cycles

# %% [markdown]
# ### 3.3 Chaînes compte → compte → commerçant
# Un virement suivi d'un paiement chez un commerçant par le destinataire : c'est le chemin que
# prend l'argent une fois reçu.

# %%
sc.setJobGroup("p6-motif-chaines", "P6 Motif : chaînes compte -> compte -> commerçant")
chaines = (g.find("(a)-[t]->(b); (b)-[p]->(m)")
           .filter("t.relationship = 'TRANSFERS_TO' AND p.relationship = 'PAYS'")
           .select(F.col("a.id").alias("expediteur"), F.col("b.id").alias("intermediaire"),
                   F.col("m.id").alias("commercant"), F.col("m.categorie").alias("categorie"),
                   F.col("t.montant_total_mad").alias("montant_vire_mad"),
                   F.col("p.montant_total_mad").alias("montant_paye_mad"),
                   F.col("t.premiere").alias("premier_virement"), F.col("p.derniere").alias("dernier_paiement"))
           .cache())
n_chaines = chrono(durees_gf, "motif chaînes", chaines.count)
print(f"Chaînes compte -> compte -> commerçant : {n_chaines}")
chaines.orderBy(F.desc("montant_vire_mad")).show(8, False)
chaines.groupBy("categorie").agg(F.count("*").alias("chaines"),
                                 F.round(F.sum("montant_paye_mad"), 2).alias("montant_paye_mad")) \
       .orderBy(F.desc("chaines")).show()

# %% [markdown]
# ### 3.4 Degrés et comptes collecteurs
# Sur le graphe des transferts, `inDegrees` compte les **expéditeurs distincts** d'un compte (les
# arêtes sont agrégées par couple). `aggregateMessages` fait remonter le long des arêtes le nombre
# et le montant des virements reçus.

# %%
sc.setJobGroup("p6-degres", "P6 Degrés GraphFrames")
degres_gf = chrono(durees_gf, "degrees", lambda: g_transferts.degrees.cache())
n_deg = chrono(durees_gf, "degrees", lambda: degres_gf.count())
entrants_gf = chrono(durees_gf, "inDegrees", lambda: (lambda d: (d.count(), d)[1])(g_transferts.inDegrees.cache()))
sortants_gf = chrono(durees_gf, "outDegrees", lambda: (lambda d: (d.count(), d)[1])(g_transferts.outDegrees.cache()))

virements_recus = g_transferts.aggregateMessages(
    F.sum(AM.msg).alias("nb_virements_recus"), sendToDst=AM.edge["nb_transactions"])
montant_recu = g_transferts.aggregateMessages(
    F.sum(AM.msg).alias("montant_recu_mad"), sendToDst=AM.edge["montant_total_mad"])

receveurs = (entrants_gf.withColumnRenamed("inDegree", "nb_expediteurs")
             .join(virements_recus, "id").join(montant_recu, "id")
             .join(sortants_gf.withColumnRenamed("outDegree", "nb_destinataires"), "id", "left").na.fill(0)
             .withColumn("montant_moyen_mad", F.round(F.col("montant_recu_mad") / F.col("nb_virements_recus"), 2))
             .withColumn("montant_recu_mad", F.round("montant_recu_mad", 2))
             .cache())
print(f"Comptes ayant au moins un transfert : {n_deg}")
print("Répartition du nombre d'expéditeurs distincts par compte :")
receveurs.groupBy("nb_expediteurs").count().orderBy("nb_expediteurs").show(30)
receveurs.orderBy(F.desc("nb_expediteurs")).show(8, False)

# %% [markdown]
# ### 3.5 Composantes connexes du graphe comptes–appareils
# Deux comptes sont dans la même composante s'ils sont reliés par une chaîne d'appareils communs.
# Une composante ordinaire contient un seul compte et son ou ses téléphones.

# %%
sc.setJobGroup("p6-composantes-appareils", "P6 Composantes comptes–appareils")
g_comptes_appareils = GraphFrame(v.filter(F.col("type").isin("wallet", "device")),
                                 e.filter(F.col("relationship") == "USES_DEVICE"))
composantes_app = chrono(durees_gf, "connectedComponents (comptes–appareils)", lambda: (
    g_comptes_appareils.connectedComponents(algorithm="graphx")
    .groupBy("component")
    .agg(F.count(F.when(F.col("type") == "wallet", 1)).alias("nb_comptes"),
         F.count(F.when(F.col("type") == "device", 1)).alias("nb_appareils"),
         F.sort_array(F.collect_list(F.when(F.col("type") == "wallet", F.col("id")))).alias("comptes"),
         F.sort_array(F.collect_list(F.when(F.col("type") == "device", F.col("id")))).alias("appareils"))
    .cache()))
print("Taille des composantes (nombre de comptes -> nombre de composantes) :")
composantes_app.groupBy("nb_comptes").count().orderBy("nb_comptes").show()

# %% [markdown]
# Mesures GraphFrames sur le graphe des transferts, pour la comparaison avec GraphX : composantes
# connexes et PageRank (GraphFrames délègue ces deux algorithmes à GraphX).

# %%
sc.setJobGroup("p6-gf-algos", "P6 GraphFrames : composantes et PageRank des transferts")
cc_gf = chrono(durees_gf, "connectedComponents", lambda: (
    lambda d: (d.count(), d)[1])(g_transferts.connectedComponents(algorithm="graphx").select("id", "component").cache()))
pr_gf = chrono(durees_gf, "pageRank(tol=1e-4)", lambda: (
    lambda d: (d.count(), d)[1])(g_transferts.pageRank(resetProbability=0.15, tol=0.0001).vertices
                                 .select("id", "pagerank").cache()))

# Résultats GraphFrames rapatriés sur le driver : la session va être fermée pour laisser le cluster à GraphX
gf_degres = (v.filter(F.col("type") == "wallet").select("id")
             .join(entrants_gf, "id", "left").join(sortants_gf, "id", "left").join(degres_gf, "id", "left")
             .join(cc_gf, "id", "left").join(pr_gf, "id", "left")
             .na.fill(0, ["inDegree", "outDegree", "degree"]).toPandas())
receveurs_pd = receveurs.toPandas()
composantes_app_pd = composantes_app.filter(F.col("nb_comptes") >= 2).toPandas()
repartition_composantes_app = composantes_app.groupBy("nb_comptes").count().orderBy("nb_comptes").toPandas()
chaines_pd = chaines.toPandas()
aretes_pd = e.toPandas()
sommets_pd = v.toPandas()
print("Temps GraphFrames (s) :", durees_gf)
spark.stop()

# %% [markdown]
# ## 4. GraphX (Scala) sur les mêmes tables
# Le script `graphx/AnalyseGraphX.scala` relit les deux tables Parquet, attribue à chaque sommet un
# `VertexId` numérique unique (rang de l'identifiant trié), construit `Graph(verticesRDD, edgesRDD)`
# puis calcule `degrees`, `connectedComponents` et `pageRank` sur le graphe des transferts. Il est
# lancé avec `spark-shell`, le REPL Scala livré avec Spark, sur le même cluster :
#
# ```bash
# docker compose exec jupyter spark-shell --master spark://spark-master:7077 \
#     --conf spark.driver.host=jupyter -i graphx/AnalyseGraphX.scala
# ```
# Une seule application occupe les 4 cœurs du cluster : la session PySpark a donc été fermée juste
# avant, et sera rouverte ensuite.

# %%
commande = ["spark-shell", "--master", os.environ.get("SPARK_MASTER", "spark://spark-master:7077"),
            "--conf", "spark.driver.host=jupyter", "--conf", "spark.ui.showConsoleProgress=false",
            "--conf", "spark.sql.shuffle.partitions=8",
            "-i", "/opt/workspace/graphx/AnalyseGraphX.scala"]
(RESULTS / "partie6_graphx.json").unlink(missing_ok=True)      # un ancien bilan ne doit pas masquer un échec
t0 = time.perf_counter()
execution = subprocess.run(commande, capture_output=True, text=True, stdin=subprocess.DEVNULL, timeout=1500)
duree_graphx_totale = round(time.perf_counter() - t0, 1)
(RESULTS / "partie6_graphx.log").write_text(execution.stdout, encoding="utf-8")
debut = execution.stdout.find("Graphe complet")
print(execution.stdout[debut - 1 if debut > 0 else 0:])
print(f"Code de retour {execution.returncode} — durée totale spark-shell {duree_graphx_totale} s")
if execution.returncode != 0:
    print(execution.stderr[-3000:])
bilan_graphx = json.loads((RESULTS / "partie6_graphx.json").read_text(encoding="utf-8"))

# %% [markdown]
# ## 5. Comparer les deux analyses
# Même sous-graphe (transferts entre comptes), mêmes tables Parquet : les degrés doivent être
# strictement identiques, compte par compte.

# %%
spark = creer_session()
sc = spark.sparkContext
v = spark.read.parquet(f"{GRAPHE}/vertices").cache()
e = spark.read.parquet(f"{GRAPHE}/edges").cache()

gx = spark.read.parquet(GRAPHX).toPandas().rename(columns={
    "in_degree": "gx_in", "out_degree": "gx_out", "degree": "gx_degree",
    "component": "gx_component", "component_size": "gx_component_size", "pagerank": "gx_pagerank"})
comparaison = gf_degres.rename(columns={"inDegree": "gf_in", "outDegree": "gf_out", "degree": "gf_degree",
                                        "component": "gf_component", "pagerank": "gf_pagerank"}) \
                       .merge(gx, on="id", how="outer")
identiques = ((comparaison.gf_in == comparaison.gx_in) & (comparaison.gf_out == comparaison.gx_out)
              & (comparaison.gf_degree == comparaison.gx_degree))
# une composante est définie par l'ensemble de ses membres : on compare les partitions, pas les étiquettes
partition_gf = comparaison.groupby("gf_component")["id"].apply(frozenset)
partition_gx = comparaison.groupby("gx_component")["id"].apply(frozenset)
memes_composantes = set(partition_gf) == set(partition_gx)
ecart_pagerank = float((comparaison.gf_pagerank - comparaison.gx_pagerank).abs().max())
top_gf = set(comparaison.nlargest(10, "gf_pagerank")["id"])
top_gx = set(comparaison.nlargest(10, "gx_pagerank")["id"])

print(f"Comptes comparés : {len(comparaison)}")
print(f"Degrés (entrant, sortant, total) identiques : {int(identiques.sum())} / {len(comparaison)}")
print(f"Composantes connexes : {partition_gf.size} (GraphFrames) / {partition_gx.size} (GraphX) — mêmes ensembles : {memes_composantes}")
print(f"PageRank : écart absolu maximal {ecart_pagerank:.2e} — top 10 commun : {len(top_gf & top_gx)} / 10")
comparaison.sort_values("gx_in", ascending=False)[
    ["id", "gf_in", "gx_in", "gf_out", "gx_out", "gf_degree", "gx_degree", "gf_pagerank", "gx_pagerank"]].head(10)

# %%
temps = pd.DataFrame({
    "calcul": ["degrees", "inDegrees", "outDegrees", "connectedComponents", "pageRank(tol=1e-4)"],
    "GraphFrames — PySpark, DataFrames (s)": [durees_gf.get(k) for k in
        ["degrees", "inDegrees", "outDegrees", "connectedComponents", "pageRank(tol=1e-4)"]],
    "GraphX — Scala, RDD (s)": [bilan_graphx["durees_s"].get(k) for k in
        ["degrees", "inDegrees", "outDegrees", "connectedComponents", "pageRank(tol=1e-4)"]],
})
bilan["comparaison"] = {
    "comptes_compares": int(len(comparaison)), "degres_identiques": int(identiques.sum()),
    "composantes_graphframes": int(partition_gf.size), "composantes_graphx": int(partition_gx.size),
    "memes_composantes": bool(memes_composantes), "ecart_max_pagerank": ecart_pagerank,
    "top10_pagerank_commun": len(top_gf & top_gx), "temps": temps.to_dict("records"),
    "duree_totale_spark_shell_s": duree_graphx_totale, "graphx": bilan_graphx,
    "temps_graphframes_s": durees_gf,
    "comptes_centraux": [
        {"id": r.id, "pagerank": round(float(r.gx_pagerank), 2), "recus_de": int(r.gx_in), "emis_vers": int(r.gx_out),
         "taille_composante": int(r.gx_component_size)}
        for r in comparaison.nlargest(6, "gx_pagerank").itertuples()]}
temps

# %% [markdown]
# **Lecture de la comparaison.**
# - *Résultats* : degrés identiques, mêmes composantes, mêmes PageRank — attendu, puisque
#   GraphFrames confie `connectedComponents` et `pageRank` à GraphX. Seules les étiquettes de
#   composantes diffèrent (plus petit `VertexId` d'un côté, identifiant interne de l'autre).
# - *API* : GraphFrames garde les identifiants métier et tous les attributs dans des DataFrames ;
#   les motifs s'écrivent en une ligne (`find`) et profitent de Catalyst. GraphX impose un
#   `VertexId` de type `Long` et des RDD typés, mais donne accès à Pregel et aux opérateurs de
#   bas niveau (`subgraph`, `aggregateMessages`, `mapTriplets`), en Scala uniquement.
# - *Temps* : sur un graphe de cette taille, tout est dominé par les coûts fixes (planification
#   des jobs, lecture S3A) ; les degrés sont de simples agrégations, les algorithmes itératifs
#   coûtent une série de jobs par itération.
# - *Centralité* : un PageRank élevé désigne un compte qui reçoit beaucoup de virements — un
#   collecteur frauduleux, mais aussi une association ou un petit commerce informel. C'est un
#   indicateur de structure, à croiser avec d'autres signaux.

# %% [markdown]
# ## 6. Identifier les anomalies avec des seuils explicites

# %%
SEUIL_COMPTES_PAR_APPAREIL = 3      # un appareil utilisé par au moins 3 comptes
SEUIL_EXPEDITEURS = 10              # un compte qui reçoit d'au moins 10 expéditeurs distincts...
SEUIL_MONTANT_MOYEN_MAD = 200.0     # ...des virements de faible montant moyen
SEUIL_TOURS_CYCLE = 1               # présence d'un cycle A -> B -> C -> A (au moins un tour complet)
SEUIL_COMPTES_PAR_COMPOSANTE = 3    # au moins 3 comptes reliés par des appareils communs

verite = json.loads(VERITE.read_text(encoding="utf-8"))
vrais_appareils = {s["device_id"] for s in verite["shared_devices"]}
vrais_collecteurs = {c["wallet"] for c in verite["collectors"]}


def rotation(a, b, c):
    """Cycle orienté a -> b -> c -> a ramené à la rotation qui commence par le plus petit compte."""
    return min([(a, b, c), (b, c, a), (c, a, b)])


vrais_cycles = {rotation(*r["wallets"]) for r in verite["circular_rings"]}

suspects_appareils = appareils_partages[appareils_partages.nb_comptes >= SEUIL_COMPTES_PAR_APPAREIL].copy()
suspects_collecteurs = receveurs_pd[(receveurs_pd.nb_expediteurs >= SEUIL_EXPEDITEURS)
                                    & (receveurs_pd.montant_moyen_mad <= SEUIL_MONTANT_MOYEN_MAD)] \
    .sort_values("nb_expediteurs", ascending=False).copy()
suspects_cycles = cycles[cycles.nb_tours >= SEUIL_TOURS_CYCLE].copy()
suspects_composantes = composantes_app_pd[composantes_app_pd.nb_comptes >= SEUIL_COMPTES_PAR_COMPOSANTE].copy()

suspects_appareils["scenario_injecte"] = suspects_appareils.device_id.isin(vrais_appareils)
suspects_collecteurs["scenario_injecte"] = suspects_collecteurs.id.isin(vrais_collecteurs)
suspects_cycles["scenario_injecte"] = [rotation(r.compte_a, r.compte_b, r.compte_c) in vrais_cycles
                                       for r in suspects_cycles.itertuples()]
suspects_composantes["scenario_injecte"] = [bool(set(r.appareils) & vrais_appareils)
                                            for r in suspects_composantes.itertuples()]

print(f"Appareils partagés (>= {SEUIL_COMPTES_PAR_APPAREIL} comptes) : {len(suspects_appareils)}")
display(suspects_appareils[["device_id", "nb_comptes", "scenario_injecte"]])
print(f"Comptes collecteurs (>= {SEUIL_EXPEDITEURS} expéditeurs, montant moyen <= {SEUIL_MONTANT_MOYEN_MAD:.0f} MAD) : "
      f"{len(suspects_collecteurs)}")
display(suspects_collecteurs[["id", "nb_expediteurs", "nb_virements_recus", "montant_recu_mad",
                              "montant_moyen_mad", "nb_destinataires", "scenario_injecte"]])
print(f"Transferts circulaires (cycle de 3 comptes) : {len(suspects_cycles)}")
display(suspects_cycles)
print(f"Composantes comptes–appareils (>= {SEUIL_COMPTES_PAR_COMPOSANTE} comptes) : {len(suspects_composantes)}")
display(suspects_composantes[["component", "nb_comptes", "nb_appareils", "scenario_injecte"]])

# %% [markdown]
# ### Vérification : les scénarios injectés sont-ils retrouvés ? Combien de faux positifs ?
# `producer.py` écrit la liste des acteurs qu'il a injectés dans `data/injected_scenarios_kafka.json`.
# Cette vérité terrain ne sert qu'ici, pour évaluer les seuils ; la détection ne la lit jamais.

# %%
def evaluer(nom, detectes: set, verite_terrain: set) -> dict:
    vp = len(detectes & verite_terrain)
    return {"anomalie": nom, "injectés": len(verite_terrain), "signalés": len(detectes),
            "retrouvés": vp, "manqués": len(verite_terrain - detectes), "faux positifs": len(detectes - verite_terrain),
            "précision": round(vp / len(detectes), 3) if detectes else None,
            "rappel": round(vp / len(verite_terrain), 3) if verite_terrain else None}


evaluation = pd.DataFrame([
    evaluer("appareil partagé", set(suspects_appareils.device_id), vrais_appareils),
    evaluer("transfert circulaire", {rotation(r.compte_a, r.compte_b, r.compte_c)
                                     for r in suspects_cycles.itertuples()}, vrais_cycles),
    evaluer("compte collecteur", set(suspects_collecteurs.id), vrais_collecteurs),
])
evaluation

# %% [markdown]
# Les seuils retenus ne signalent ici aucun compte ordinaire. Ce résultat tient au générateur, dont
# les fraudes sont très marquées : pour **estimer les faux positifs**, on fait varier les seuils.

# %%
lignes = []
for seuil in [2, 3, 4, 5, 8, 10, 15]:
    signales = set(receveurs_pd[receveurs_pd.nb_expediteurs >= seuil].id)
    signales_montant = set(receveurs_pd[(receveurs_pd.nb_expediteurs >= seuil)
                                        & (receveurs_pd.montant_moyen_mad <= SEUIL_MONTANT_MOYEN_MAD)].id)
    lignes.append({"seuil expéditeurs": seuil,
                   "signalés": len(signales), "faux positifs": len(signales - vrais_collecteurs),
                   "signalés (avec montant moyen <= 200)": len(signales_montant),
                   "faux positifs (avec montant)": len(signales_montant - vrais_collecteurs),
                   "collecteurs retrouvés": len(signales_montant & vrais_collecteurs)})
sensibilite_collecteurs = pd.DataFrame(lignes)

tous_appareils = aretes_pd[aretes_pd.relationship == "USES_DEVICE"].groupby("dst")["src"].nunique()
sensibilite_appareils = pd.DataFrame([
    {"seuil comptes par appareil": s, "signalés": int((tous_appareils >= s).sum()),
     "faux positifs": int(len(set(tous_appareils[tous_appareils >= s].index) - vrais_appareils))}
    for s in [2, 3, 5, 10]])
bilan["evaluation"] = evaluation.to_dict("records")
bilan["sensibilite_collecteurs"] = sensibilite_collecteurs.to_dict("records")
bilan["sensibilite_appareils"] = sensibilite_appareils.to_dict("records")
display(sensibilite_collecteurs, sensibilite_appareils)

# %% [markdown]
# ## 7. Restituer : exports Parquet, visualisation, métriques du tableau de bord
# Une ligne par cas inhabituel, avec l'indicateur mesuré, le seuil dépassé et la justification,
# dans `lake/gold/graph_analysis/`, partitionné par type d'anomalie.

# %%
def texte_comptes(comptes, limite=4):
    comptes = list(comptes)
    return ", ".join(comptes[:limite]) + (f" et {len(comptes) - limite} autres" if len(comptes) > limite else "")


aretes_tr = aretes_pd[aretes_pd.relationship == "TRANSFERS_TO"]
aretes_app = aretes_pd[aretes_pd.relationship == "USES_DEVICE"]
type_de = dict(zip(sommets_pd.id, sommets_pd.type))


def liens_de(aretes):
    """Arêtes du sous-graphe d'un cas : le tableau de bord les redessine telles quelles."""
    return [(r.src, r.dst, r.relationship, int(r.nb_transactions),
             0.0 if pd.isna(r.montant_total_mad) else float(round(r.montant_total_mad, 2)),
             type_de.get(r.src, "wallet"), type_de.get(r.dst, "wallet")) for r in aretes.itertuples()]


cas = []
for r in suspects_appareils.itertuples():
    liens = aretes_app[aretes_app.dst == r.device_id]
    cas.append(("appareil_partage", r.device_id, "device", "nb_comptes", float(r.nb_comptes),
                float(SEUIL_COMPTES_PAR_APPAREIL), list(r.comptes), liens_de(liens),
                int(liens.nb_transactions.sum()), float(round(liens.montant_total_mad.sum(), 2)),
                f"Appareil utilisé par {r.nb_comptes} comptes distincts ({texte_comptes(r.comptes)})",
                bool(r.scenario_injecte)))
for r in suspects_cycles.itertuples():
    tour = [(r.compte_a, r.compte_b), (r.compte_b, r.compte_c), (r.compte_c, r.compte_a)]
    liens = aretes_tr[[(s, d) in tour for s, d in zip(aretes_tr.src, aretes_tr.dst)]]
    cas.append(("transfert_circulaire", f"{r.compte_a}>{r.compte_b}>{r.compte_c}", "cycle", "nb_tours",
                float(r.nb_tours), float(SEUIL_TOURS_CYCLE), [r.compte_a, r.compte_b, r.compte_c], liens_de(liens),
                int(r.nb_virements), float(r.montant_total_mad),
                f"Cycle {r.compte_a} -> {r.compte_b} -> {r.compte_c} -> {r.compte_a} parcouru {r.nb_tours} fois",
                bool(r.scenario_injecte)))
for r in suspects_collecteurs.itertuples():
    entrants = aretes_tr[aretes_tr.dst == r.id]
    sortants = aretes_pd[(aretes_pd.src == r.id) & (aretes_pd.relationship.isin(["PAYS", "TRANSFERS_TO"]))]
    cas.append(("compte_collecteur", r.id, "wallet", "nb_expediteurs", float(r.nb_expediteurs),
                float(SEUIL_EXPEDITEURS), sorted(entrants.src), liens_de(entrants) + liens_de(sortants),
                int(r.nb_virements_recus), float(r.montant_recu_mad),
                f"{r.nb_virements_recus} virements reçus de {r.nb_expediteurs} expéditeurs distincts, "
                f"{r.montant_moyen_mad:.0f} MAD en moyenne", bool(r.scenario_injecte)))
for r in suspects_composantes.itertuples():
    liens = aretes_app[aretes_app.src.isin(list(r.comptes))]
    cas.append(("composante_comptes_appareils", str(r.component), "component", "nb_comptes", float(r.nb_comptes),
                float(SEUIL_COMPTES_PAR_COMPOSANTE), list(r.comptes), liens_de(liens), None, None,
                f"{r.nb_comptes} comptes reliés par {r.nb_appareils} appareils", bool(r.scenario_injecte)))

schema_cas = ("anomaly_type STRING, entity_id STRING, entity_type STRING, indicateur STRING, valeur DOUBLE, "
              "seuil DOUBLE, comptes ARRAY<STRING>, "
              "liens ARRAY<STRUCT<src: STRING, dst: STRING, relation: STRING, nb_transactions: BIGINT, "
              "montant_total_mad: DOUBLE, src_type: STRING, dst_type: STRING>>, "
              "nb_transactions BIGINT, montant_total_mad DOUBLE, justification STRING, scenario_injecte BOOLEAN")
anomalies = spark.createDataFrame(cas, schema_cas).withColumn("detecte_le", F.current_timestamp())
sc.setJobGroup("p6-export-gold", "P6 Export Gold : graph_analysis par type d'anomalie")
anomalies.coalesce(1).write.mode("overwrite").partitionBy("anomaly_type").parquet(GOLD_GRAPHES)

relu = spark.read.parquet(GOLD_GRAPHES)
relu.groupBy("anomaly_type").agg(F.count("*").alias("cas"),
                                 F.sum(F.col("scenario_injecte").cast("int")).alias("dont_scenarios_injectes")) \
    .orderBy("anomaly_type").show(truncate=False)
relu.select("anomaly_type", "entity_id", "indicateur", "valeur", "seuil", "justification") \
    .orderBy("anomaly_type", F.desc("valeur")).show(20, truncate=70)

# %% [markdown]
# ### Représentation visuelle de sous-graphes suspects

# %%
import math

import matplotlib
matplotlib.use("Agg")
import matplotlib.patheffects as effets
import matplotlib.pyplot as plt
from matplotlib.lines import Line2D
from matplotlib.patches import FancyArrowPatch

COULEURS = {"wallet": "#257de0", "device": "#f47230", "merchant": "#00b894"}
LIBELLES = {"wallet": "compte", "device": "appareil", "merchant": "commerçant"}
ENCRE, ENCRE_2, TRAIT, POINTE, CRITIQUE = "#191919", "#666666", "#c2c2c2", "#8a8a8a", "#dc3c3d"
HALO = [effets.withStroke(linewidth=2.2, foreground="#ffffff")]


def rayon_pt(aire):
    """Rayon, en points, d'un marqueur matplotlib dont l'aire est donnée en points²."""
    return math.sqrt(aire / math.pi)


def cercle(elements, ouverture=0.0, rayons=(1.0,)):
    """Répartit les éléments sur un cercle. `ouverture` laisse un secteur libre à droite (en degrés) ;
    plusieurs `rayons` sont alternés pour que des sommets nombreux ne se chevauchent pas."""
    n, positions = len(elements), {}
    for i, element in enumerate(elements):
        if ouverture:
            angle = -ouverture / 2 - (360.0 - ouverture) * i / max(n - 1, 1)
        else:
            angle = 90.0 - 360.0 * i / n
        r = rayons[i % len(rayons)]
        positions[element] = (r * math.cos(math.radians(angle)), r * math.sin(math.radians(angle)))
    return positions


def etiqueter(ax, position, texte, vers=(0.0, -1.0), ecart=8.0, encadre=False, taille=6.5, couleur=ENCRE):
    """Écrit `texte` à `ecart` points du sommet dans la direction `vers` : le texte ne recouvre pas le sommet."""
    dx, dy = vers
    ax.annotate(texte, xy=position, xytext=(dx * ecart, dy * ecart), textcoords="offset points",
                ha="left" if dx > 0.35 else "right" if dx < -0.35 else "center",
                va="bottom" if dy > 0.35 else "top" if dy < -0.35 else "center",
                fontsize=taille, color=couleur, zorder=6, linespacing=1.25,
                path_effects=None if encadre else HALO,
                bbox={"boxstyle": "round,pad=0.2", "fc": "#ffffff", "ec": "none", "alpha": 0.92} if encadre else None)


def dessiner(ax, aretes, positions, tailles, signales, titre, sous_titre, cadre=(-1.6, 1.6), taille_pointe=4.2):
    """Trace un sous-graphe. `aretes` : (source, destination, pointe) ; `pointe` vaut 1 pour une flèche à
    l'arrivée, sinon la fraction du trajet où placer la pointe (arêtes nombreuses vers un même sommet)."""
    for src, dst, pointe in aretes:
        (x0, y0), (x1, y1) = positions[src], positions[dst]
        if pointe >= 1:
            ax.add_patch(FancyArrowPatch((x0, y0), (x1, y1), arrowstyle="-|>", mutation_scale=8, color=POINTE,
                                         linewidth=0.9, shrinkA=rayon_pt(tailles[src]) + 4.5,
                                         shrinkB=rayon_pt(tailles[dst]) + 4.5, zorder=1))
            continue
        ax.plot([x0, x1], [y0, y1], color=TRAIT, linewidth=0.6, zorder=1)
        orientation = math.degrees(math.atan2(y1 - y0, x1 - x0)) - 90.0
        ax.plot([x0 + pointe * (x1 - x0)], [y0 + pointe * (y1 - y0)], marker=(3, 0, orientation),
                markersize=taille_pointe, color=POINTE, linestyle="", zorder=2)
    for sommet in signales:  # anneau rouge séparé du sommet par un liseré blanc
        x, y = positions[sommet]
        r = rayon_pt(tailles[sommet])
        ax.scatter([x], [y], s=math.pi * (r + 3.6) ** 2, color=CRITIQUE, linewidths=0, zorder=3)
        ax.scatter([x], [y], s=math.pi * (r + 1.8) ** 2, color="#ffffff", linewidths=0, zorder=3)
    noeuds = list(positions)
    ax.scatter([positions[n][0] for n in noeuds], [positions[n][1] for n in noeuds],
               s=[tailles[n] for n in noeuds], c=[COULEURS[type_de.get(n, "wallet")] for n in noeuds],
               edgecolors="#ffffff", linewidths=0.6, zorder=4)
    ax.text(0.0, 1.085, titre, transform=ax.transAxes, fontsize=9, fontweight="bold", color=ENCRE, va="bottom")
    ax.text(0.0, 1.005, sous_titre, transform=ax.transAxes, fontsize=7, color=ENCRE_2, va="bottom")
    ax.set_xlim(*cadre)
    ax.set_ylim(-1.3, 1.3)
    ax.set_aspect("equal")
    ax.axis("off")


def montant(valeur):
    return f"{valeur:,.0f} MAD".replace(",", " ")


GRAND, MOYEN, PETIT = 250, 80, 18
figure, axes = plt.subplots(1, 3, figsize=(7.4, 2.8), facecolor="#ffffff")

# (a) appareil partagé : chaque compte pointe vers l'appareil qu'il utilise
appareil = suspects_appareils.sort_values("nb_comptes", ascending=False).iloc[0]
comptes_app = sorted(aretes_app[aretes_app.dst == appareil.device_id].src)
positions = {**cercle(comptes_app), appareil.device_id: (0.0, 0.0)}
dessiner(axes[0], [(c, appareil.device_id, 0.38) for c in comptes_app], positions,
         {**{c: MOYEN for c in comptes_app}, appareil.device_id: GRAND}, {appareil.device_id},
         "Appareil partagé", f"{appareil.nb_comptes} comptes utilisent le même appareil")
etiqueter(axes[0], (0.0, 0.0), appareil.device_id, ecart=rayon_pt(GRAND) + 6, encadre=True)
for compte in comptes_app[3:6]:  # quelques comptes nommés, à titre d'exemple
    etiqueter(axes[0], positions[compte], compte, vers=positions[compte], ecart=rayon_pt(MOYEN) + 3)

# (b) transfert circulaire : les mêmes fonds reviennent à leur point de départ
cycle = suspects_cycles.iloc[0]
membres = [cycle.compte_a, cycle.compte_b, cycle.compte_c]
virements = list(zip(membres, membres[1:] + membres[:1]))
positions = dict(zip(membres, [(0.0, 0.78), (0.98, -0.74), (-0.98, -0.74)]))
dessiner(axes[1], [(src, dst, 1) for src, dst in virements], positions, {m: GRAND for m in membres}, set(membres),
         "Transfert circulaire", f"Les fonds font {cycle.nb_tours} fois le tour de 3 comptes")
for membre, vers in zip(membres, [(0, 1), (0, -1), (0, -1)]):
    etiqueter(axes[1], positions[membre], membre, vers=vers, ecart=rayon_pt(GRAND) + 6)
for (src, dst), vers in zip(virements, [(1, 0.4), (0, -1), (-1, 0.4)]):
    lien = aretes_tr[(aretes_tr.src == src) & (aretes_tr.dst == dst)].iloc[0]
    milieu = ((positions[src][0] + positions[dst][0]) / 2, (positions[src][1] + positions[dst][1]) / 2)
    etiqueter(axes[1], milieu, f"{lien.nb_transactions} virements\n{montant(lien.montant_total_mad)}",
              vers=vers, ecart=7, taille=6.2, couleur=ENCRE_2)

# (c) compte collecteur : de nombreux petits virements entrants, puis ce qu'il fait de l'argent
collecteur = suspects_collecteurs.iloc[0]
expediteurs = sorted(aretes_tr[aretes_tr.dst == collecteur.id].src)
sorties = aretes_pd[(aretes_pd.src == collecteur.id) & aretes_pd.relationship.isin(["PAYS", "TRANSFERS_TO"])
                    & ~aretes_pd.dst.isin(expediteurs)].sort_values("montant_total_mad", ascending=False).head(2)
positions = {**cercle(expediteurs, ouverture=26.0 + 18.0 * max(len(sorties) - 1, 0), rayons=(1.12,)),
             collecteur.id: (0.0, 0.0)}
tailles = {**{e: PETIT for e in expediteurs}, collecteur.id: GRAND}
# pointes en quinconce : 56 flèches arrivant au même sommet se recouvriraient
aretes_collecteur = [(e, collecteur.id, 0.52 if i % 2 else 0.34) for i, e in enumerate(expediteurs)]
for i, sortie in enumerate(sorties.itertuples()):
    positions[sortie.dst] = (1.62, 0.0 if len(sorties) == 1 else 0.32 - 0.64 * i)
    tailles[sortie.dst] = MOYEN
    aretes_collecteur.append((collecteur.id, sortie.dst, 1))
dessiner(axes[2], aretes_collecteur, positions, tailles, {collecteur.id}, "Compte collecteur",
         f"{collecteur.nb_virements_recus} petits virements venus de {collecteur.nb_expediteurs} comptes",
         cadre=(-1.27, 1.93), taille_pointe=3.0)
etiqueter(axes[2], (0.0, 0.0), collecteur.id, ecart=rayon_pt(GRAND) + 6, encadre=True)
for i, sortie in enumerate(sorties.itertuples()):  # au plus deux sorties : la première au-dessus, l'autre en dessous
    etiqueter(axes[2], positions[sortie.dst], f"{sortie.dst}\n{montant(sortie.montant_total_mad)}",
              vers=(0, 1) if (len(sorties) > 1 and i == 0) else (0, -1), ecart=rayon_pt(MOYEN) + 3)

legende = [Line2D([0], [0], marker="o", linestyle="", markersize=6.5, markerfacecolor=COULEURS[t],
                  markeredgecolor="#ffffff", label=LIBELLES[t]) for t in ["wallet", "device", "merchant"]]
legende.append(Line2D([0], [0], marker="o", linestyle="", markersize=6.5, markerfacecolor="#ffffff",
                      markeredgecolor=CRITIQUE, markeredgewidth=1.6, label="élément signalé (seuil dépassé)"))
legende.append(Line2D([0], [0], marker=(3, 0, -90), markersize=4.5, markerfacecolor=POINTE, markeredgecolor=POINTE,
                      color=TRAIT, linewidth=0.8, label="sens de l'opération"))
figure.legend(handles=legende, loc="lower center", ncol=5, frameon=False, fontsize=7, labelcolor=ENCRE_2,
              handletextpad=0.4, columnspacing=1.8)
figure.subplots_adjust(left=0.01, right=0.99, top=0.84, bottom=0.10, wspace=0.03)
CAPTURES.mkdir(parents=True, exist_ok=True)
figure.savefig(CAPTURES / "p6_sous_graphes_suspects.png", dpi=300, facecolor="#ffffff")
figure.set_dpi(150)
display(figure)
plt.close(figure)

# %% [markdown]
# La figure est enregistrée dans `rapport/captures/p6_sous_graphes_suspects.png` (le backend `Agg`, choisi
# pour ne dépendre d'aucun affichage, ne la montre pas dans la sortie de la cellule) :
#
# ![Sous-graphes suspects : un exemple par type d'anomalie](../rapport/captures/p6_sous_graphes_suspects.png)

# %% [markdown]
# ### Métriques pour le tableau de bord conformité
# Le tableau de bord lit `lake/gold/graph_analysis/` ; le même résumé est écrit dans
# `results/partie6_graphes.json` pour le rapport.

# %%
bilan["seuils"] = {"comptes_par_appareil": SEUIL_COMPTES_PAR_APPAREIL, "expediteurs": SEUIL_EXPEDITEURS,
                   "montant_moyen_mad": SEUIL_MONTANT_MOYEN_MAD, "tours_cycle": SEUIL_TOURS_CYCLE,
                   "comptes_par_composante": SEUIL_COMPTES_PAR_COMPOSANTE}
bilan["motifs"] = {"paires_appareil_partage": int(sum(n * (n - 1) // 2 for n in appareils_partages.nb_comptes)),
                   "appareils_partages": int(len(appareils_partages)), "cycles": int(len(cycles)),
                   "chaines_compte_compte_commercant": int(n_chaines)}
bilan["cas_suspects"] = {
    "appareils_partages": suspects_appareils[["device_id", "nb_comptes", "scenario_injecte"]].to_dict("records"),
    "transferts_circulaires": suspects_cycles.to_dict("records"),
    "comptes_collecteurs": suspects_collecteurs[["id", "nb_expediteurs", "nb_virements_recus", "montant_recu_mad",
                                                 "montant_moyen_mad", "scenario_injecte"]].to_dict("records"),
    "composantes_comptes_appareils": suspects_composantes[["component", "nb_comptes", "nb_appareils",
                                                           "scenario_injecte"]].to_dict("records")}
bilan["repartition_expediteurs"] = receveurs_pd.nb_expediteurs.value_counts().sort_index().to_dict()
bilan["repartition_composantes_comptes_appareils"] = dict(zip(repartition_composantes_app.nb_comptes.astype(int),
                                                              repartition_composantes_app["count"].astype(int)))
(RESULTS / "partie6_graphes.json").write_text(json.dumps(bilan, indent=2, ensure_ascii=False, default=str) + "\n",
                                               encoding="utf-8")
pd.DataFrame({"indicateur": ["sommets", "arêtes", "appareils partagés signalés", "transferts circulaires signalés",
                             "comptes collecteurs signalés", "composantes comptes–appareils signalées"],
              "valeur": [bilan["graphe"]["sommets"], bilan["graphe"]["aretes"], len(suspects_appareils),
                         len(suspects_cycles), len(suspects_collecteurs), len(suspects_composantes)]})

# %% [markdown]
# ## Limites
# - **Données simulées** : les fraudes injectées sont nettes (15 comptes sur un appareil, des
#   dizaines d'expéditeurs). Sur des données réelles les seuils seraient à calibrer, et un appareil
#   familial ou une cagnotte associative déclencherait les mêmes signaux.
# - **Graphe statique** : les arêtes agrègent toute la période ; l'ordre et l'espacement des
#   virements d'un cycle ne sont pas exploités.
# - **Cycles de longueur 3 seulement** : un circuit à 4 comptes ou plus échappe au motif.
# - **Composantes des transferts** : avec des virements aléatoires entre 5 000 comptes, une
#   composante géante se forme ; sa taille ne dit rien, c'est pourquoi le seuil de composante porte
#   sur le graphe comptes–appareils.
# - **Hors watermark** : les événements arrivés avec plus de 10 minutes de retard ne sont pas en
#   Silver, donc pas dans le graphe.

# %%
spark.stop()
