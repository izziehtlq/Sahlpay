#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Génère le rapport du Jalon 1 (Parties 1 à 3) en HTML puis en PDF.

Les chiffres, tableaux et graphiques sont lus dans ../results/ (produits par les notebooks) :
relancer les notebooks puis ce script suffit à mettre le rapport à jour.

Usage :
    pip install playwright          # utilise Microsoft Edge déjà installé (aucun navigateur téléchargé)
    python rapport/build_report.py
"""
import html
import json
from pathlib import Path

# ----------------------------------------------------------------------------- à compléter
BINOME = "[Nom Prénom 1] — [Nom Prénom 2]"
DEPOT = "https://github.com/izziehtlq/Sahlpay"
# -----------------------------------------------------------------------------

HERE = Path(__file__).resolve().parent
RES = HERE.parent / "results"
p2 = json.loads((RES / "partie2_rdd.json").read_text(encoding="utf-8"))
p3 = json.loads((RES / "partie3_sparksql.json").read_text(encoding="utf-8"))
explain_txt = (RES / "explain_jointure.txt").read_text(encoding="utf-8").strip()
mc_ls = (RES / "mc_ls_lake.txt").read_text(encoding="utf-8").strip()
kafka_desc = (RES / "kafka_topic_describe.txt").read_text(encoding="utf-8").strip()
truth = json.loads((HERE.parent / "data" / "injected_scenarios.json").read_text(encoding="utf-8"))

NNBSP = " "   # espace fine insécable (séparateur de milliers)


def fr(x, nd=2):
    return f"{x:,.{nd}f}".replace(",", NNBSP).replace(".", ",")


def esc(s):
    return html.escape(str(s))


# ----------------------------------------------------------------------------- graphiques SVG
# Spécifications (skill dataviz) : une seule série -> une seule couleur (slot 1 #257de0, validée),
# barres <= 24 px, extrémité arrondie 4 px côté donnée et carrée côté ligne de base, grille en
# filets 1 px #e7e7e7, ligne de base #c2c2c2, textes en encres neutres, étiquettes sélectives.
FONT = "system-ui, -apple-system, 'Segoe UI', sans-serif"


def svg_hbar(rows, ticks, scale_max, tick_fmt, value_fmt, labelled, label_w=118, width=360, bar=14, step=24,
             aria=""):
    n = len(rows)
    plot_w = width - label_w - 64
    top, axis_h = 4, 22
    h = top + n * step + axis_h
    x0 = label_w
    out = [f'<svg viewBox="0 0 {width} {h}" width="100%" role="img" aria-label="{esc(aria)}" '
           f'xmlns="http://www.w3.org/2000/svg" font-family="{FONT}">']
    for t in ticks:
        x = x0 + plot_w * t / scale_max
        out.append(f'<line x1="{x:.1f}" y1="{top}" x2="{x:.1f}" y2="{top + n * step}" stroke="#e7e7e7" stroke-width="1"/>')
        out.append(f'<text x="{x:.1f}" y="{top + n * step + 14}" font-size="9" fill="#666666" text-anchor="middle" '
                   f'style="font-variant-numeric:tabular-nums">{esc(tick_fmt(t))}</text>')
    for i, (label, v) in enumerate(rows):
        y = top + i * step + (step - bar) / 2
        w = max(plot_w * v / scale_max, 1)
        r = min(4, w / 2, bar / 2)
        d = (f"M{x0},{y:.2f} H{x0 + w - r:.2f} A{r},{r} 0 0 1 {x0 + w:.2f},{y + r:.2f} "
             f"V{y + bar - r:.2f} A{r},{r} 0 0 1 {x0 + w - r:.2f},{y + bar:.2f} H{x0} Z")
        out.append(f'<path d="{d}" fill="#257de0"><title>{esc(label)} : {esc(value_fmt(v))}</title></path>')
        out.append(f'<text x="{x0 - 7}" y="{y + bar / 2 + 3.4:.1f}" font-size="9.5" fill="#191919" '
                   f'text-anchor="end">{esc(label)}</text>')
        if label in labelled:
            out.append(f'<text x="{x0 + w + 5:.1f}" y="{y + bar / 2 + 3.4:.1f}" font-size="9" fill="#191919" '
                       f'style="font-variant-numeric:tabular-nums">{esc(value_fmt(v))}</text>')
    out.append(f'<line x1="{x0}" y1="{top}" x2="{x0}" y2="{top + n * step}" stroke="#c2c2c2" stroke-width="1"/>')
    out.append("</svg>")
    return "".join(out)


villes = sorted(p2["montant_par_ville"], key=lambda r: -r["montant_total_mad"])
total_encaisse = sum(r["montant_total_mad"] for r in villes)
part_casa = 100 * villes[0]["montant_total_mad"] / total_encaisse
chart_villes = svg_hbar(
    [(r["ville"], r["montant_total_mad"]) for r in villes],
    ticks=[0, 250_000, 500_000, 750_000, 1_000_000], scale_max=1_100_000,
    tick_fmt=lambda t: "0" if t == 0 else (f"{t // 1000:.0f} k" if t < 1_000_000 else "1 M"),
    value_fmt=lambda v: f"{fr(v, 0)} MAD", labelled={villes[0]["ville"], villes[-1]["ville"]},
    aria="Montant encaissé par ville, en MAD")

bench = p3["bench"]
noms_bench = {"RDD (Python, JSON)": "RDD", "DataFrame (JSON)": "DataFrame", "Spark SQL (JSON)": "Spark SQL",
              "DataFrame (Parquet Silver)": "DataFrame Parquet"}
t_bench = {noms_bench[b["API"]]: b["médiane (s)"] for b in bench}
plus_rapide = min(t_bench, key=t_bench.get)
chart_bench = svg_hbar(
    list(t_bench.items()), ticks=[0, 0.2, 0.4, 0.6, 0.8], scale_max=0.9,
    tick_fmt=lambda t: "0" if t == 0 else f"{fr(t, 1)} s", value_fmt=lambda v: f"{fr(v, 2)} s",
    labelled={"RDD", plus_rapide}, label_w=104, aria="Temps médian par API, en secondes")
udf = p3["udf"]
chart_udf = svg_hbar(
    [("UDF Python", udf["t_udf_s"]), ("when/otherwise", udf["t_native_s"])],
    ticks=[0, 0.25, 0.5, 0.75, 1.0, 1.25], scale_max=1.4,
    tick_fmt=lambda t: "0" if t == 0 else f"{fr(t, 2)}".rstrip("0").rstrip(",") + " s",
    value_fmt=lambda v: f"{fr(v, 2)} s", labelled={"UDF Python", "when/otherwise"}, label_w=104,
    aria="Temps médian UDF Python contre when/otherwise, en secondes")

# ----------------------------------------------------------------------------- tableaux
def table(headers, rows, num_cols=()):
    th = "".join(f'<th class="{"num" if i in num_cols else ""}">{h}</th>' for i, h in enumerate(headers))
    trs = "".join("<tr>" + "".join(f'<td class="{"num" if i in num_cols else ""}">{c}</td>'
                                   for i, c in enumerate(r)) + "</tr>" for r in rows)
    return f"<table><thead><tr>{th}</tr></thead><tbody>{trs}</tbody></table>"


tab_villes = table(["Ville", "Montant total (MAD)", "Transactions", "Montant moyen (MAD)"],
                   [[esc(r["ville"]), fr(r["montant_total_mad"]), fr(r["nb_transactions"], 0),
                     fr(r["montant_moyen_mad"])] for r in villes]
                   + [["<b>Total</b>", f"<b>{fr(total_encaisse)}</b>",
                       f"<b>{fr(sum(r['nb_transactions'] for r in villes), 0)}</b>",
                       f"<b>{fr(total_encaisse / sum(r['nb_transactions'] for r in villes))}</b>"]],
                   num_cols=(1, 2, 3))
tab_top5 = table(["Commerçant", "Nom", "Ville", "Catégorie", "Paiements validés"],
                 [[r["merchant_id"], esc(r["nom"]), r["ville"], r["catégorie"], r["nb_paiements_valides"]]
                  for r in p2["top5_commercants"]], num_cols=(4,))

VILLES = ["Casablanca", "Rabat", "Marrakech", "Fes", "Tanger", "Agadir", "Meknes", "Oujda", "Kenitra", "Tetouan"]
pivot_rows = []
for r in p3["pivot_categorie_ville"]:
    pivot_rows.append([f"<b>{esc(r['category'])}</b>"]
                      + [fr(r[v] / 1000, 1) if r[v] else "—" for v in VILLES] + [f"<b>{fr(r['TOTAL'] / 1000, 1)}</b>"])
tab_pivot = table(["Catégorie"] + VILLES + ["Total"], pivot_rows, num_cols=tuple(range(1, 12)))

ordre_bandes = {"micro": 0, "standard": 1, "eleve": 2}
bandes = sorted(p3["bandes"], key=lambda b: ordre_bandes[b["amount_band"]])
n_val = sum(b["nb_transactions"] for b in bandes)
tab_bandes = table(["Tranche", "Seuils (MAD)", "Transactions validées", "Part", "Montant (MAD)"],
                   [[f"<code>{b['amount_band']}</code>", f'<span style="white-space:nowrap">{s}</span>',
                     fr(b["nb_transactions"], 0), f"{fr(100 * b['nb_transactions'] / n_val, 1)} %",
                     fr(b["montant_total_mad"])]
                    for b, s in zip(bandes, ["&lt; 50", f"50 à 2{NNBSP}000", f"&gt; 2{NNBSP}000"])],
                   num_cols=(2, 3, 4))

stages = p2["job_q3"]["stages"]
st = p2["statuts"]
stats = truth["stats"]
scen = stats["scenario_transactions"]
j = p3["jointure"]
t_rdd, t_df, t_sql, t_pq = (t_bench["RDD"], t_bench["DataFrame"], t_bench["Spark SQL"], t_bench["DataFrame Parquet"])

# ----------------------------------------------------------------------------- document
CSS = """
body { font-family: "Segoe UI", system-ui, sans-serif; font-size: 9.4pt; line-height: 1.42; color: #191919; margin: 0; }
h1 { font-size: 18pt; margin: 0 0 1mm; letter-spacing: -0.2px; }
h2 { font-size: 12.5pt; margin: 5mm 0 2mm; padding-bottom: 1mm; border-bottom: 1px solid #c2c2c2; break-after: avoid; }
h3 { font-size: 10.2pt; margin: 3.2mm 0 1.2mm; break-after: avoid; }
p { margin: 0 0 1.8mm; text-align: justify; }
ul, ol { margin: 0 0 2mm; padding-left: 5mm; }
li { margin-bottom: 0.8mm; text-align: justify; }
table { border-collapse: collapse; width: 100%; font-size: 8.3pt; margin: 1mm 0 2.5mm; break-inside: avoid; }
th, td { border-bottom: 1px solid #e7e7e7; padding: 0.9mm 1.4mm; text-align: left; vertical-align: top; }
th { color: #666666; font-weight: 600; border-bottom: 1px solid #c2c2c2; }
.num { text-align: right; font-variant-numeric: tabular-nums; white-space: nowrap; }
code, pre { font-family: Consolas, "Cascadia Mono", monospace; }
code { font-size: 8.4pt; background: #f2f2f2; padding: 0 0.6mm; border-radius: 2px; }
pre { font-size: 7.4pt; line-height: 1.3; background: #f9f9f9; border: 1px solid rgba(11,11,11,0.10);
      border-radius: 4px; padding: 1.8mm 2.2mm; white-space: pre-wrap; word-break: break-all; margin: 1mm 0 2.5mm;
      break-inside: avoid; }
pre.long { break-inside: auto; font-size: 6.5pt; }
figure { margin: 1.5mm 0 3mm; break-inside: avoid; }
figure img { width: 100%; border: 1px solid rgba(11,11,11,0.10); border-radius: 4px; display: block; }
figcaption { font-size: 7.9pt; color: #666666; margin-top: 1mm; }
.grid2 { display: grid; grid-template-columns: 1fr 1fr; gap: 5mm; align-items: start; }
.grid-chart { display: grid; grid-template-columns: 1.05fr 0.95fr; gap: 5mm; align-items: center; }
.grid-plan { display: grid; grid-template-columns: 0.6fr 0.4fr; gap: 5mm; align-items: start; }
.grid-bench { display: grid; grid-template-columns: 0.85fr 1.15fr; gap: 5mm; align-items: center; }
.grid-lineage { display: grid; grid-template-columns: 0.46fr 0.54fr; gap: 5mm; align-items: start; }
.header { border-bottom: 2px solid #191919; padding-bottom: 2.5mm; margin-bottom: 3mm; }
.kicker { font-size: 8.3pt; color: #666666; text-transform: uppercase; letter-spacing: 0.6px; }
.sub { font-size: 11pt; color: #191919; margin: 0.5mm 0 2mm; }
.meta { font-size: 8.6pt; color: #666666; }
.box { background: #f9f9f9; border: 1px solid rgba(11,11,11,0.10); border-radius: 6px; padding: 2.5mm 3.5mm; margin: 2mm 0 3mm; }
.box ul { margin: 0; }
.chart-title { font-size: 8.6pt; font-weight: 600; margin: 0 0 1mm; }
.chart-sub { font-size: 7.9pt; color: #666666; margin: 0 0 1.5mm; }
.page-break { break-before: page; }
"""

doc = f"""<!DOCTYPE html>
<html lang="fr"><head><meta charset="utf-8"><title>SahlPay — Rapport Jalon 1</title><style>{CSS}</style></head>
<body>

<div class="header">
  <div class="kicker">EMSI · 5ème année · Écosystème Big Data 2 · Année universitaire 2026–2027</div>
  <h1>Plateforme Big Data SahlPay — Rapport du Jalon 1</h1>
  <div class="sub">Parties 1, 2 et 3 : mise en place du cluster, traitement batch RDD, Spark SQL et DataFrames</div>
  <div class="meta">Binôme : {esc(BINOME)} &nbsp;·&nbsp; Rendu le 29/11/2026 &nbsp;·&nbsp; Dépôt Git : {esc(DEPOT)}</div>
</div>

<div class="box"><ul>
  <li><b>Environnement</b> déployé avec Docker Compose : Kafka 3.9 (KRaft), Spark 3.5.10 <i>standalone</i>
  (1 Master + 2 Workers, 4 cœurs), MinIO et Jupyter/PySpark ; topic <code>transactions</code> à 3 partitions,
  bucket <code>lake</code> (couches Bronze et Silver remplies).</li>
  <li><b>Historique</b> de {fr(p2['nb_events'], 0)} événements ({fr(stats['n_transactions'], 0)} transactions)
  analysé en RDD puis en DataFrame et en SQL : résultats identiques. {fr(total_encaisse, 0)} MAD encaissés,
  dont {fr(part_casa, 1)} % à Casablanca.</li>
  <li><b>Couche Silver</b> Parquet partitionnée par ville : {fr(p3['n_clean'], 0)} événements nettoyés
  ({fr(p3['n_brut'] - p3['n_clean'], 0)} doublons supprimés).</li>
  <li><b>Mesures</b> : DataFrame {fr(t_rdd / t_df, 1)}× plus rapide que l'API RDD ; <code>when/otherwise</code>
  {fr(udf['t_udf_s'] / udf['t_native_s'], 1)}× plus rapide qu'une UDF Python.</li>
</ul></div>

<h2>1. Environnement et données</h2>
<h3>1.1 Architecture déployée</h3>
{table(["Service", "Image", "Rôle", "Accès (hôte)"], [
    ["Kafka", "<code>apache/kafka:3.9.2</code> (mode KRaft, sans ZooKeeper)", "bus de messages, topic <code>transactions</code> (3 partitions)", "<code>localhost:9092</code>"],
    ["Spark Master", "<code>sahlpay/spark:3.5.10</code>", "<i>Cluster Manager</i> standalone", "<code>spark://spark-master:7077</code>, UI 8080"],
    ["Spark Workers ×2", "<code>sahlpay/spark:3.5.10</code>", "2 cœurs et 1 Go chacun ; hébergent les executors", "UI 8081, 8082"],
    ["MinIO", "<code>pgsty/minio:RELEASE.2026-08-04</code>", "stockage objet S3, bucket <code>lake</code>", "API 9000, console 9001"],
    ["Jupyter + PySpark", "<code>sahlpay/spark:3.5.10</code>", "héberge le driver (notebooks)", "8888 (Spark UI 4040)"],
    ["History Server", "<code>sahlpay/spark:3.5.10</code>", "DAG et stages des applications terminées", "18080"],
])}
<ul>
  <li><b>Une image unique</b> (construite depuis <code>apache/spark:3.5.10</code>, Java 17, Python 3.10) pour le driver et les
  executors : mêmes versions de Spark et de Python des deux côtés (sinon PySpark refuse d'exécuter les tâches), avec les
  connecteurs intégrés : <code>hadoop-aws 3.3.4</code> (S3A vers MinIO), <code>spark-sql-kafka</code> et Delta Lake 3.2.1
  pour le Jalon 2.</li>
  <li><b>MinIO</b> : l'image officielle <code>minio/minio</code> n'est plus distribuée (retirée de Docker Hub et de quay.io) ;
  nous utilisons la build communautaire <code>pgsty/minio</code>, même serveur MinIO (sa console s'intitule « Silo »).</li>
  <li>Configuration Spark commune dans <code>conf/spark-defaults.conf</code> (S3A, journal d'événements, 8 partitions de
  shuffle). Tous les ports sont publiés sur 127.0.0.1 ; l'UI du Master est publiée sur le port 8090 de notre poste,
  dont le 8080 était déjà occupé (réglable dans <code>.env</code>).</li>
</ul>

<h3>1.2 Données</h3>
<p><code>producer.py --mode file --n 50000</code> génère {fr(stats['n_events'], 0)} événements JSON
({fr(stats['n_transactions'], 0)} transactions entre le 01/11 et le 16/11/2026), un par changement d'état :
INITIATED {fr(st['INITIATED'], 0)}, AUTHORIZED {fr(st['AUTHORIZED'], 0)}, COMPLETED {fr(st['COMPLETED'], 0)},
REJECTED {fr(st['REJECTED'], 0)}, REVERSED {fr(st['REVERSED'], 0)}. Comme demandé, il simule
{fr(100 * stats['n_late_events'] / stats['n_events'], 1)} % d'événements en retard (jusqu'à 15 minutes),
{fr(100 * stats['n_duplicate_events'] / stats['n_events'], 1)} % de doublons (même <code>tx_id</code> et même
<code>status</code>) et {sum(scen.values())} transactions de fraude injectées ({scen['shared_device']} via
{len(truth['shared_devices'])} appareils partagés, {scen['circular_ring']} transferts circulaires A → B → C → A,
{scen['collector']} virements vers {len(truth['collectors'])} comptes collecteurs), décrites dans
<code>data/injected_scenarios.json</code> pour la Partie 6. Le référentiel <code>merchants.json</code> compte
300 commerçants (10 villes, 8 catégories). Les deux fichiers sont copiés dans la couche Bronze
(<code>lake/bronze/history/</code>, <code>lake/bronze/merchants/</code>).</p>

<h2>2. Partie 1 — Mise en place du cluster et positionnement</h2>
<div class="grid2">
<div>
<p>La <code>SparkSession</code> du notebook se connecte au Master (<code>spark://spark-master:7077</code>) :</p>
<pre>Version de Spark   : 3.5.10
Master             : spark://spark-master:7077
appName            : SahlPay-P1-Cluster
defaultParallelism : 4 cœurs disponibles</pre>
<p>Le Master alloue un executor par Worker (<code>spark-worker-1</code> et <code>spark-worker-2</code>, 2 cœurs
chacun) : 8 tâches de test se répartissent 4 / 4 entre les deux conteneurs. Le bucket est créé par le service
<code>minio-init</code> (<code>mc mb local/lake</code>) et le topic par <code>kafka-init</code> :</p>
<pre>{esc(kafka_desc)}</pre>
</div>
<figure><img src="captures/p1_minio_lake.png" alt="Console MinIO"><figcaption>Figure 2 — Console MinIO : bucket
<code>lake</code> avec les couches <code>bronze/</code> et <code>silver/</code>.</figcaption></figure>
</div>
<figure><img src="captures/p1_spark_master_ui_crop.png" alt="UI du Spark Master"><figcaption>Figure 1 — UI du Spark Master :
2 Workers <b>ALIVE</b> (4 cœurs, 2 Go) et une application en cours (capture complète, avec les applications des
Parties 1 à 3 terminées : <code>rapport/captures/p1_spark_master_ui.png</code>).</figcaption></figure>

<h3>2.1 Rôle des composants dans notre déploiement</h3>
<ul>
  <li><b>Driver</b> — le processus Python + JVM du conteneur <code>jupyter</code>, c'est-à-dire notre notebook. Il exécute
  le programme, traduit les transformations en DAG, découpe ce DAG en <i>stages</i> aux frontières de shuffle puis en
  tâches (une par partition), envoie les tâches aux executors et récupère les résultats des actions. Il héberge aussi la
  Spark UI (port 4040).</li>
  <li><b>Cluster Manager</b> — le Spark Master <i>standalone</i>. Les Workers s'y enregistrent avec leurs ressources ;
  quand une application démarre, il demande aux Workers de lancer des executors (ici 768 Mo et tous les cœurs libres).
  Il ne traite aucune donnée.</li>
  <li><b>Executors</b> — une JVM par Worker et par application, soit 2 × 2 cœurs : 4 tâches en parallèle, d'où
  <code>defaultParallelism = 4</code>. Ils exécutent les tâches, démarrent les processus Python nécessaires aux fonctions
  PySpark, gardent les partitions mises en cache et écrivent ou lisent les fichiers de shuffle.</li>
  <li><b>SparkContext</b> — l'objet créé dans le driver par la <code>SparkSession</code> : il représente la connexion au
  cluster (enregistrement auprès du Master, obtention des executors), crée les RDD, gère broadcasts et accumulateurs
  et porte la configuration (accès S3A à MinIO). <code>spark.stop()</code> libère les executors.</li>
</ul>

<h3>2.2 Deux limites de MapReduce corrigées par Spark</h3>
<ol>
  <li><b>Écriture sur disque entre chaque étape.</b> Un job MapReduce se limite à une phase <i>map</i> et une phase
  <i>reduce</i> ; chaque étape supplémentaire est un nouveau job qui relit et réécrit HDFS (avec réplication). Notre
  traitement (lecture JSON → filtre → agrégats par ville → jointure avec le référentiel → écriture Parquet) exigerait une
  chaîne de jobs et autant d'écritures intermédiaires. Spark compile toute la chaîne en un seul DAG, enchaîne en mémoire
  les transformations d'un même stage et peut garder un jeu de données en cache : en Partie 2, le cache accélère
  l'agrégation de {fr(p2['duree_sans_cache_s'] / p2['duree_avec_cache_s'], 1)}× ; le gain sera bien plus fort pour les
  algorithmes itératifs de la Partie 6 (PageRank, composantes connexes).</li>
  <li><b>Traitement par lots uniquement, à forte latence.</b> MapReduce traite un jeu de données fini et relance des JVM à
  chaque job : il ne peut pas produire d'indicateurs en quasi temps réel. SahlPay veut des KPI par ville sur des fenêtres
  de 10 minutes alimentées par Kafka ; Spark Structured Streaming les calcule en micro-batchs avec le même moteur et la
  même API DataFrame que le batch (Parties 4 et 5). Spark ajoute aussi un modèle de programmation riche (jointures, SQL,
  fenêtres, graphes) là où MapReduce impose de tout exprimer en <i>map</i> et <i>reduce</i>.</li>
</ol>

<h2>3. Partie 2 — Traitement batch avec SparkCore (RDD)</h2>
<p>Chaîne : <code>sc.textFile(…, minPartitions=4)</code> → <code>map(json.loads)</code> → <code>filter</code> sur
<code>COMPLETED</code> ({fr(p2['nb_completed'], 0)} événements) → <code>map((city, amount_mad))</code> →
<code>reduceByKey(add)</code>. La moyenne est obtenue en un seul passage en transportant le couple
<code>(somme, nombre)</code> dans <code>reduceByKey</code> puis <code>mapValues</code> ; la variante
<code>aggregateByKey</code> donne les mêmes valeurs. Chiffres calculés sur les données brutes, comme demandé.</p>
<div class="grid-chart">
<div>{tab_villes}</div>
<div><div class="chart-title">Montant encaissé par ville</div>
<div class="chart-sub">MAD, événements COMPLETED</div>{chart_villes}</div>
</div>

<p><b>Top 5 des commerçants</b> (paiements validés), avec <code>takeOrdered(5, key=…)</code> : un top 5 par partition puis
une fusion sur le driver, sans tri global. <code>sortBy</code> + <code>take</code> donne les mêmes commerçants au prix d'un
shuffle supplémentaire (l'ordre des ex aequo à 59 peut varier). Les cinq sont à Tanger : peu de commerçants (21) pour
une clientèle locale importante, donc beaucoup de paiements par commerçant.</p>
{tab_top5}

<div class="grid-lineage">
<div>
<p><b>Lineage</b> de <code>montant_par_ville</code> (<code>toDebugString()</code>). Le préfixe <code>(4)</code> donne le
nombre de partitions ; le décrochage <code>+-</code> marque la frontière de shuffle entre les deux stages.</p>
<pre>{esc(p2['lineage'])}</pre>

</div>
<figure><img src="captures/p2_dag_job_reduceByKey.png" alt="DAG du job"><figcaption>Figure 3 — Spark UI (History Server),
job {p2['job_q3']['job_id']} « montant total par ville » : DAG à <b>{p2['job_q3']['nb_stages']} stages</b>. Stage
{stages[0]['stage']} : lecture de 11,3 Mio et pré-agrégation, {stages[0]['tâches']} tâches ; stage {stages[1]['stage']} :
lecture du shuffle ({fr(stages[1]['shuffle lu (o)'], 0)} octets) et agrégation finale.</figcaption></figure>
</div>
{table(["Opérations", "Nature"], [
    ["<code>textFile</code>, <code>map</code>, <code>filter</code>, <code>mapValues</code>", "transformations <i>lazy</i>, dépendances étroites : enchaînées dans un même stage"],
    ["<code>reduceByKey</code>, <code>aggregateByKey</code>, <code>sortBy</code>", "transformations <i>lazy</i>, dépendances larges : shuffle, nouveau stage"],
    ["<code>count</code>, <code>take</code>, <code>collect</code>, <code>countByValue</code>, <code>takeOrdered</code>, <code>collectAsMap</code>", "<b>actions</b> : déclenchent un job et renvoient un résultat au driver"],
])}

<p><b>Stages et shuffle.</b> Le job compte {p2['job_q3']['nb_stages']} stages. <code>reduceByKey</code> doit réunir toutes
les valeurs d'une même ville dans la même partition : c'est une dépendance large, qui impose de redistribuer les données
entre executors (shuffle) et sépare les deux stages. Spark applique d'abord l'addition dans chaque partition
(<i>map-side combine</i>) : seuls {fr(stages[0]['shuffle écrit (o)'], 0)} octets de sommes partielles traversent le réseau,
au lieu des {fr(p2['nb_completed'], 0)} événements. <b>Tolérance aux pannes :</b> un RDD est immuable et connaît son lineage ;
si un executor disparaît, Spark recalcule uniquement les partitions perdues en rejouant <code>textFile → map → filter →
map</code> sur les blocs d'origine relus dans MinIO, sans avoir répliqué les données intermédiaires comme HDFS.</p>
<p><b>Mesures.</b> Premier passage {fr(p2['job_q3']['duree_s'])} s ; médianes : {fr(p2['duree_sans_cache_s'])} s sans cache,
{fr(p2['duree_avec_cache_s'])} s avec <code>cache()</code>. <b>Qualité :</b> {fr(p2['doublons']['cles'], 0)} couples
(<code>tx_id</code>, <code>status</code>) apparaissent en double, dont {p2['doublons']['copies_completed']} événements
COMPLETED : les montants bruts sont surestimés d'environ 2 % ; le dédoublonnage est fait en Partie 3.</p>

<h2>4. Partie 3 — Spark SQL et DataFrames</h2>
<p><b>Lecture avec schéma explicite.</b> <code>transactions_history.jsonl</code> et <code>merchants.json</code> sont lus avec
un <code>StructType</code> (10 et 6 champs ; <code>amount_mad</code> en <code>double</code>, <code>event_time</code> en
<code>timestamp</code>) : pas de passe d'inférence sur les données, types garantis. <b>Montant par ville :</b> l'API
DataFrame (<code>filter</code>, <code>groupBy</code>, <code>agg</code>) et Spark SQL (<code>createOrReplaceTempView</code> +
<code>spark.sql</code>) donnent exactement les chiffres de la Partie 2, et leurs plans optimisés sont identiques (vérifié dans
le notebook) : ce sont deux syntaxes pour la même requête Catalyst.</p>
<p><b>Nettoyage et jointure.</b> <code>dropDuplicates(["tx_id", "status"])</code> et des contrôles de validité ramènent
{fr(p3['n_brut'], 0)} événements à {fr(p3['n_clean'], 0)}. Les paiements P2M validés sont joints aux 300 commerçants
(aucun paiement orphelin, villes cohérentes) pour obtenir le montant encaissé par catégorie et par ville :</p>
{tab_pivot}
<p class="muted" style="font-size:8pt">Milliers de MAD. « — » : aucun commerçant de cette catégorie dans la ville.
L'e-commerce et l'habillement dominent en montant malgré moins de transactions que l'épicerie : paniers moyens plus élevés.</p>

<h3>4.1 UDF <code>amount_band</code> contre <code>when/otherwise</code></h3>
<div class="grid2">
<div>{tab_bandes}
<p>Les deux versions donnent un résultat identique sur toutes les lignes. Pour mesurer l'écart, le calcul est répété sur
{fr(udf['n_lignes'], 0)} lignes (montants dupliqués 20 fois, en cache) : médiane de 5 essais après préchauffage.</p></div>
<div><div class="chart-title">Temps médian du calcul des tranches</div>
<div class="chart-sub">secondes, {fr(udf['n_lignes'], 0)} lignes</div>{chart_udf}</div>
</div>
<p>La version native est {fr(udf['t_udf_s'] / udf['t_native_s'], 1)}× plus rapide : (1) le <code>CASE WHEN</code> reste dans la
JVM, alors que la UDF envoie chaque ligne à un processus Python (sérialisation <i>pickle</i>) puis récupère le résultat ;
(2) Catalyst voit l'expression et peut la simplifier ou l'éliminer, alors qu'une UDF est une boîte noire ; (3) Tungsten la
compile dans le code Java généré (<i>whole-stage codegen</i>, marqueur <code>*(1)</code>), tandis que le nœud
<code>BatchEvalPython</code> de la UDF interrompt ce pipeline.</p>

<h3>4.2 Couche Silver en Parquet</h3>
<div class="grid2">
<div>
<p>Le résultat nettoyé, enrichi de <code>event_date</code>, <code>amount_band</code> et de la catégorie du commerçant
(jointure <i>left</i>, <code>null</code> pour les P2P), est écrit dans <code>lake/silver/transactions_history/</code>,
partitionné par <code>city</code> en {fr(p3['ecriture_silver_s'])} s. <code>repartition("city")</code> donne un seul
fichier par ville : 10 fichiers Snappy, environ 1,1 Mio au total contre 11,4 Mio de JSON. Relecture : {fr(p3['n_clean'], 0)}
lignes. Un filtre sur la ville n'ouvre qu'un dossier (élagage de partitions) :</p>
<pre>FileScan parquet [status,city] … PartitionFilters: [isnotnull(city), (city = Rabat)]</pre>
</div>
<figure><img src="captures/p3_minio_silver_partitions.png" alt="Partitions Silver"><figcaption>Figure 4 — Partitions
<code>city=…</code> de la couche Silver dans MinIO (liste complète des objets en annexe B).</figcaption></figure>
</div>

<h3>4.3 <code>explain(True)</code> de la jointure et stratégie physique</h3>
<div class="grid-plan">
<div>
<ul>
  <li><b>Plan logique <i>parsed</i> puis <i>analyzed</i></b> : l'arbre des opérations écrites (<code>Relation json</code> →
  <code>Filter</code> → <code>Deduplicate</code> → <code>Filter</code> P2M/COMPLETED → <code>Join Inner</code> →
  <code>Aggregate</code> → <code>Sort</code>) ; l'analyse résout les colonnes et les types
  (<code>montant_total_mad: double</code>, <code>nb_paiements: bigint</code>).</li>
  <li><b>Plan optimisé par Catalyst</b> : <code>status = COMPLETED</code> est poussé sous le dédoublonnage (c'est une de
  ses clés) et fusionné avec les contrôles de validité ; <code>type = P2M</code> reste au-dessus, car il porte sur une
  colonne agrégée par <code>first()</code>. Le <code>Deduplicate</code> devient un <code>Aggregate</code> sur
  (<code>tx_id</code>, <code>status</code>). Les colonnes inutiles disparaissent (<code>event_date</code>, nom du
  commerçant…) et des filtres <code>isnotnull</code> sont ajoutés sur les clés de jointure.</li>
  <li><b>Plan physique</b> : <code>FileScan json</code> avec <code>PushedFilters</code> et un <code>ReadSchema</code> réduit
  aux colonnes utiles (le scan ne renvoie que les 15 407 événements COMPLETED) ; dédoublonnage en
  <code>SortAggregate</code> partiel puis final autour d'un premier <code>Exchange hashpartitioning(tx_id, status)</code> ;
  puis <b><code>BroadcastHashJoin … BuildRight</code></b> ; agrégation partielle, <code>Exchange</code> par
  (catégorie, ville), agrégation finale ; <code>Exchange rangepartitioning</code> et <code>Sort</code> pour le tri.
  Les blocs <code>*(n)</code> sont compilés par Tungsten ; AQE (<code>AdaptiveSparkPlan</code>,
  <code>AQEShuffleRead coalesced</code>) réduit à l'exécution le nombre de partitions de shuffle. Sortie complète en annexe A.</li>
</ul>
</div>
<figure><img src="captures/p3_sql_plan_jointure_zoom.png" alt="Plan SQL"><figcaption>Figure 5 — Spark UI, onglet SQL :
section de la jointure. 15 098 transactions validées uniques → 10 503 paiements P2M, joints aux 300 commerçants
diffusés (<code>BroadcastExchange</code>) puis agrégés en 74 couples (catégorie, ville). Graphe complet :
<code>rapport/captures/p3_sql_plan_jointure.png</code>.</figcaption></figure>
</div>
<p><b>Stratégie de jointure.</b> Le référentiel (300 lignes, 43 Kio) est sous le seuil
<code>spark.sql.autoBroadcastJoinThreshold</code> (10 Mio) : Catalyst choisit un <b>BroadcastHashJoin</b> ; la petite table
est diffusée à chaque executor et la grande n'est pas redistribuée pour la jointure. Avec le seuil à <code>-1</code>, le plan
devient un <b>SortMergeJoin</b> (shuffle et tri des deux côtés). Sur notre volume, les deux temps restent du même ordre
({fr(j['t_bhj_s'])} s contre {fr(j['t_smj_s'])} s, écart dans le bruit de mesure) : la lecture JSON et le dédoublonnage dominent
et il ne reste que 10 503 paiements à joindre. Le broadcast devient déterminant quand la table des transactions compte des
millions de lignes.</p>

<h3>4.4 RDD, DataFrame et Dataset</h3>
{table(["", "RDD", "DataFrame", "Dataset"], [
    ["Typage", "objets sans schéma ; typés à la compilation en Scala (<code>RDD[T]</code>)", "lignes <code>Row</code> avec schéma ; erreurs de colonne détectées à l'analyse", "typé à la compilation (<i>case class</i>) et schéma ; Scala/Java uniquement"],
    ["Optimisation", "aucune : les lambdas sont des boîtes noires", "Catalyst (pushdown, élagage, choix de jointure) + Tungsten (code généré, format binaire)", "Catalyst + Tungsten via des encodeurs ; les lambdas typées restent opaques"],
    ["En PySpark", "lambdas exécutées dans des processus Python", "exécution entièrement dans la JVM", "non disponible (DataFrame = <code>Dataset[Row]</code>)"],
    ["Temps mesuré", f"{fr(t_rdd)} s", f"{fr(t_df)} s (SQL {fr(t_sql)} s ; Parquet {fr(t_pq)} s)", "—"],
])}
<div class="grid-bench">
<div><div class="chart-title">Montant par ville : temps médian par API</div>
<div class="chart-sub">secondes, 5 essais après préchauffage, même session</div>{chart_bench}</div>
<p style="margin:0">À calcul identique, le DataFrame est {fr(t_rdd / t_df, 1)}× plus rapide que le RDD et le SQL {fr(t_rdd / t_sql, 1)}× (même plan :
l'écart DataFrame/SQL relève du bruit). Le RDD parse le JSON et exécute ses lambdas en Python, ligne par ligne, avec
sérialisation entre JVM et Python ; le DataFrame lit le JSON dans la JVM, applique le filtre dès la lecture et agrège en
code généré. Le Parquet stocke dix fois moins d'octets et ne lit que les colonnes utiles, mais sur ce petit volume il paie
l'ouverture de 10 petits fichiers sur S3 ({fr(t_pq)} s) : son avantage apparaît à plus grande échelle. Sur 50 000 événements,
les coûts fixes de planification pèsent encore beaucoup ; l'écart entre API grandit avec le volume. Conclusion : DataFrame
et SQL par défaut ; RDD réservé aux données non structurées ou au contrôle bas niveau.</p>
</div>

<h2>Annexe A — Sortie de <code>explain(True)</code> (jointure de la Partie 3)</h2>
<pre class="long">{esc(explain_txt)}</pre>

<h2>Annexe B — Preuves</h2>
<p><code>mc ls --recursive local/lake/</code> (couches Bronze et Silver ; la couche Gold arrive au Jalon 2) :</p>
<pre class="long">{esc(mc_ls)}</pre>
<p>Notebooks exécutés avec leurs sorties : <code>notebooks/01_partie1_cluster.ipynb</code>,
<code>02_partie2_rdd.ipynb</code>, <code>03_partie3_sparksql.ipynb</code> ; mesures brutes dans <code>results/</code> ;
captures dans <code>rapport/captures/</code>.</p>

</body></html>
"""

out_html = HERE / "rapport_jalon1.html"
out_html.write_text(doc, encoding="utf-8")
print("HTML :", out_html)

from playwright.sync_api import sync_playwright  # noqa: E402

with sync_playwright() as pw:
    browser = pw.chromium.launch(channel="msedge", headless=True)
    page = browser.new_page()
    page.goto(out_html.as_uri())
    page.wait_for_load_state("networkidle")
    out_pdf = HERE / "rapport_jalon1.pdf"
    page.pdf(path=str(out_pdf), format="A4", print_background=True,
             margin={"top": "13mm", "bottom": "15mm", "left": "14mm", "right": "14mm"},
             display_header_footer=True, header_template="<span></span>",
             footer_template='<div style="font-size:7pt;color:#666666;width:100%;text-align:center;'
                             'font-family:Segoe UI,sans-serif">SahlPay — Rapport du Jalon 1 · page '
                             '<span class="pageNumber"></span> / <span class="totalPages"></span></div>')
    browser.close()
print("PDF  :", out_pdf)
