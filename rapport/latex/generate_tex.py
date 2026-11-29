#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Génère les fragments LaTeX du rapport (valeurs, tableaux, graphiques TikZ, sorties brutes)
à partir des mesures produites par les notebooks (../../results/).

Usage : python rapport/latex/generate_tex.py   puis compiler rapport/latex/rapport.tex
"""
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent.parent
RES = ROOT / "results"
GEN = HERE / "generated"
GEN.mkdir(exist_ok=True)

p2 = json.loads((RES / "partie2_rdd.json").read_text(encoding="utf-8"))
p3 = json.loads((RES / "partie3_sparksql.json").read_text(encoding="utf-8"))
truth = json.loads((ROOT / "data" / "injected_scenarios.json").read_text(encoding="utf-8"))


def fr(x, nd=2):
    """Nombre au format français pour LaTeX : 1\\,047\\,524{,}60."""
    return f"{x:,.{nd}f}".replace(",", "\\,").replace(".", "{,}")


def write(name, text):
    (GEN / name).write_text(text.strip() + "\n", encoding="utf-8")


# ----------------------------------------------------------------------------- valeurs
villes = sorted(p2["montant_par_ville"], key=lambda r: -r["montant_total_mad"])
total = sum(r["montant_total_mad"] for r in villes)
nb_tx_completed = sum(r["nb_transactions"] for r in villes)
stats = truth["stats"]
st = p2["statuts"]
scen = stats["scenario_transactions"]
bench = {b["API"]: b["médiane (s)"] for b in p3["bench"]}
t_rdd, t_df = bench["RDD (Python, JSON)"], bench["DataFrame (JSON)"]
t_sql, t_pq = bench["Spark SQL (JSON)"], bench["DataFrame (Parquet Silver)"]
udf, jn = p3["udf"], p3["jointure"]
stages = p2["job_q3"]["stages"]

values = {
    "NbEvents": fr(stats["n_events"], 0), "NbTx": fr(stats["n_transactions"], 0),
    "NbLate": fr(stats["n_late_events"], 0), "PctLate": fr(100 * stats["n_late_events"] / stats["n_events"], 1),
    "NbDup": fr(stats["n_duplicate_events"], 0), "PctDup": fr(100 * stats["n_duplicate_events"] / stats["n_events"], 1),
    "NbScen": fr(sum(scen.values()), 0), "ScenShared": fr(scen["shared_device"], 0),
    "ScenRing": fr(scen["circular_ring"], 0), "ScenCollector": fr(scen["collector"], 0),
    "NbSharedDevices": str(len(truth["shared_devices"])), "NbRings": str(len(truth["circular_rings"])),
    "NbCollectors": str(len(truth["collectors"])),
    "StInit": fr(st["INITIATED"], 0), "StAuth": fr(st["AUTHORIZED"], 0), "StComp": fr(st["COMPLETED"], 0),
    "StRej": fr(st["REJECTED"], 0), "StRev": fr(st["REVERSED"], 0),
    "NbCompleted": fr(p2["nb_completed"], 0), "TotalEncaisse": fr(total), "TotalEncaisseRond": fr(total, 0),
    "PartCasa": fr(100 * villes[0]["montant_total_mad"] / total, 1), "VilleTop": villes[0]["ville"],
    "MontantTop": fr(villes[0]["montant_total_mad"], 0), "PanierMoyen": fr(total / nb_tx_completed),
    "JobId": str(p2["job_q3"]["job_id"]), "NbStages": str(p2["job_q3"]["nb_stages"]),
    "StageA": str(stages[0]["stage"]), "StageB": str(stages[1]["stage"]),
    "TachesA": str(stages[0]["tâches"]), "InputKo": fr(stages[0]["entrée lue (Ko)"], 0),
    "ShuffleBytes": fr(stages[0]["shuffle écrit (o)"], 0), "TJobQ": fr(p2["job_q3"]["duree_s"]),
    "TSansCache": fr(p2["duree_sans_cache_s"]), "TAvecCache": fr(p2["duree_avec_cache_s"]),
    "GainCache": fr(p2["duree_sans_cache_s"] / p2["duree_avec_cache_s"], 1),
    "DupCles": fr(p2["doublons"]["cles"], 0), "DupCompleted": fr(p2["doublons"]["copies_completed"], 0),
    "NbBrut": fr(p3["n_brut"], 0), "NbClean": fr(p3["n_clean"], 0), "NbSupprimes": fr(p3["n_brut"] - p3["n_clean"], 0),
    "NbLignesUdf": fr(udf["n_lignes"], 0), "TUdf": fr(udf["t_udf_s"]), "TNative": fr(udf["t_native_s"]),
    "GainUdf": fr(udf["t_udf_s"] / udf["t_native_s"], 1),
    "TBhj": fr(jn["t_bhj_s"]), "TSmj": fr(jn["t_smj_s"]), "TJointure": fr(jn["duree_q3_s"]),
    "TRdd": fr(t_rdd), "TDf": fr(t_df), "TSql": fr(t_sql), "TParquet": fr(t_pq),
    "GainDf": fr(t_rdd / t_df, 1), "GainSql": fr(t_rdd / t_sql, 1), "TSilver": fr(p3["ecriture_silver_s"]),
}
write("values.tex", "\n".join(f"\\newcommand{{\\{k}}}{{{v}}}" for k, v in values.items()))


# ----------------------------------------------------------------------------- graphiques TikZ
# Une seule série par graphique -> une seule couleur (vert EMSI, validé : contraste >= 3:1),
# barres fines à extrémité arrondie côté valeur et carrée côté ligne de base, grille en filets,
# étiquettes de valeurs sélectives (les valeurs exactes sont dans les tableaux voisins).
def tikz_hbar(rows, ticks, scale_max, tick_fmt, val_fmt, labelled, width=8.0, label_w=2.3, step=0.62, bar=0.34):
    plot_w = width - label_w - 1.5
    n = len(rows)
    h = n * step
    out = [r"\begin{tikzpicture}[font=\sffamily]"]
    for t in ticks:
        x = label_w + plot_w * t / scale_max
        out.append(rf"\draw[chartgrid] ({x:.3f},0.05) -- ({x:.3f},{-h:.3f});")
        out.append(rf"\node[charttick] at ({x:.3f},{-h - 0.28:.3f}) {{{tick_fmt(t)}}};")
    for i, (label, v) in enumerate(rows):
        yc = -(i + 0.5) * step
        w = max(plot_w * v / scale_max, 0.02)
        x0, x1 = label_w, label_w + w
        out.append(rf"\fill[chartbar, rounded corners=1.1pt] ({x0:.3f},{yc - bar / 2:.3f}) rectangle ({x1:.3f},{yc + bar / 2:.3f});")
        out.append(rf"\fill[chartbar] ({x0:.3f},{yc - bar / 2:.3f}) rectangle ({x0 + w / 2:.3f},{yc + bar / 2:.3f});")
        out.append(rf"\node[chartlabel, anchor=east] at ({x0 - 0.12:.3f},{yc:.3f}) {{{label}}};")
        if label in labelled:
            out.append(rf"\node[chartvalue, anchor=west] at ({x1 + 0.08:.3f},{yc:.3f}) {{{val_fmt(v)}}};")
    out.append(rf"\draw[chartaxis] ({label_w:.3f},0.05) -- ({label_w:.3f},{-h:.3f});")
    out.append(r"\end{tikzpicture}")
    return "\n".join(out)


write("chart_villes.tex", tikz_hbar(
    [(r["ville"], r["montant_total_mad"]) for r in villes],
    ticks=[0, 250_000, 500_000, 750_000, 1_000_000], scale_max=1_120_000,
    tick_fmt=lambda t: "0" if t == 0 else ("1\\,M" if t >= 1_000_000 else f"{t // 1000}\\,k"),
    val_fmt=lambda v: f"{fr(v, 0)}\\,MAD", labelled={villes[0]["ville"], villes[-1]["ville"]}))

noms = {"RDD (Python, JSON)": "RDD", "DataFrame (JSON)": "DataFrame", "Spark SQL (JSON)": "Spark SQL",
        "DataFrame (Parquet Silver)": "DataFrame Parquet"}
t_api = [(noms[b["API"]], b["médiane (s)"]) for b in p3["bench"]]
fastest = min(t_api, key=lambda kv: kv[1])[0]
write("chart_bench.tex", tikz_hbar(
    t_api, ticks=[0, 0.2, 0.4, 0.6, 0.8], scale_max=0.9, width=7.6, label_w=2.6,
    tick_fmt=lambda t: "0" if t == 0 else f"{fr(t, 1)}\\,s", val_fmt=lambda v: f"{fr(v)}\\,s",
    labelled={"RDD", fastest}))

write("chart_udf.tex", tikz_hbar(
    [("UDF Python", udf["t_udf_s"]), ("when/otherwise", udf["t_native_s"])],
    ticks=[0, 0.25, 0.5, 0.75, 1.0, 1.25], scale_max=1.4, width=7.6, label_w=2.6,
    tick_fmt=lambda t: "0" if t == 0 else (fr(t, 2).rstrip("0").rstrip("{,}") + "\\,s"),
    val_fmt=lambda v: f"{fr(v)}\\,s", labelled={"UDF Python", "when/otherwise"}))


# ----------------------------------------------------------------------------- tableaux
def rows_tex(rows):
    return "\n".join(" & ".join(r) + r" \\" for r in rows)


write("table_villes.tex", rows_tex(
    [[r["ville"], fr(r["montant_total_mad"]), fr(r["nb_transactions"], 0), fr(r["montant_moyen_mad"])] for r in villes]
) + "\n\\midrule\n" + rows_tex([[r"\textbf{Total}", rf"\textbf{{{fr(total)}}}", rf"\textbf{{{fr(nb_tx_completed, 0)}}}",
                                  rf"\textbf{{{fr(total / nb_tx_completed)}}}"]]))

write("table_top5.tex", rows_tex(
    [[r["merchant_id"], r["nom"], r["ville"], r["catégorie"], str(r["nb_paiements_valides"])]
     for r in p2["top5_commercants"]]))

write("table_stages.tex", rows_tex(
    [[str(s["stage"]), "reduceByKey" if "reduceByKey" in s["nom"] else "collect", str(s["tâches"]),
      fr(s["entrée lue (Ko)"], 0) + r"\,Ko" if s["entrée lue (Ko)"] else "--",
      fr(s["shuffle écrit (o)"], 0) + r"\,o" if s["shuffle écrit (o)"] else "--",
      fr(s["shuffle lu (o)"], 0) + r"\,o" if s["shuffle lu (o)"] else "--"] for s in stages]))

VILLES = ["Casablanca", "Rabat", "Marrakech", "Fes", "Tanger", "Agadir", "Meknes", "Oujda", "Kenitra", "Tetouan"]
write("table_pivot.tex", rows_tex(
    [[rf"\textbf{{{r['category']}}}"] + [fr(r[v] / 1000, 1) if r[v] else r"\textcolor{muted}{--}" for v in VILLES]
     + [rf"\textbf{{{fr(r['TOTAL'] / 1000, 1)}}}"] for r in p3["pivot_categorie_ville"]]))

ordre = {"micro": 0, "standard": 1, "eleve": 2}
bandes = sorted(p3["bandes"], key=lambda b: ordre[b["amount_band"]])
n_val = sum(b["nb_transactions"] for b in bandes)
seuils = {"micro": r"$<$ 50", "standard": r"50 à 2\,000", "eleve": r"$>$ 2\,000"}
write("table_bandes.tex", rows_tex(
    [[rf"\texttt{{{b['amount_band']}}}", seuils[b["amount_band"]], fr(b["nb_transactions"], 0),
      fr(100 * b["nb_transactions"] / n_val, 1) + r"\,\%", fr(b["montant_total_mad"])] for b in bandes]))

write("table_bench.tex", rows_tex(
    [[noms[b["API"]], fr(b["médiane (s)"]) + r"\,s", ", ".join(fr(e) for e in b["essais (s)"]),
      r"$\times$" + fr(t_rdd / b["médiane (s)"], 1)] for b in p3["bench"]]))

# ----------------------------------------------------------------------------- sorties brutes
write("lineage.txt", p2["lineage"])
for src, dst in [("explain_jointure.txt", "explain.txt"), ("mc_ls_lake.txt", "mc_ls.txt"),
                 ("kafka_topic_describe.txt", "kafka_describe.txt"), ("docker_compose_ps.txt", "docker_ps.txt")]:
    write(dst, (RES / src).read_text(encoding="utf-8").replace("\t", "  "))
print("Fragments générés dans", GEN)
