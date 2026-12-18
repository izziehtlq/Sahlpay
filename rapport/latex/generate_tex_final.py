#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Génère les fragments LaTeX du rapport final pour les Parties 4 à 6 (valeurs, tableaux, extraits de
journaux) à partir des mesures produites par les scripts et les notebooks (../../results/).

Usage : python rapport/latex/generate_tex.py && python rapport/latex/generate_tex_final.py
        puis compiler rapport/latex/rapport_final.tex

Une mesure absente (notebook pas encore exécuté) apparaît en orange « ?? » dans le PDF : rien
n'est inventé pour combler un trou.
"""
import json
import re
from collections import defaultdict
from datetime import datetime, timedelta
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent.parent
RES = ROOT / "results"
GEN = HERE / "generated"
GEN.mkdir(exist_ok=True)
MANQUE = r"\textcolor{emsiorange}{??}"
TOPIC = "transactions"


def charger(*chemin):
    fichier = RES.joinpath(*chemin)
    return json.loads(fichier.read_text(encoding="utf-8")) if fichier.exists() else {}


def lire(*chemin):
    fichier = RES.joinpath(*chemin)
    return fichier.read_text(encoding="utf-8") if fichier.exists() else ""


def fr(x, nd=0):
    """Nombre au format français pour LaTeX : 1\\,047\\,524{,}60."""
    return f"{float(x):,.{nd}f}".replace(",", "\\,").replace(".", "{,}")


def tex(texte):
    """Échappe les caractères spéciaux de LaTeX dans un texte brut."""
    for brut, sur in (("\\", r"\textbackslash{}"), ("_", r"\_"), ("&", r"\&"), ("%", r"\%"), ("#", r"\#"), ("$", r"\$")):
        texte = texte.replace(brut, sur)
    return texte


def write(name, text):
    (GEN / name).write_text(text.rstrip() + "\n", encoding="utf-8", newline="\n")


def rows_tex(rows, sep=r" \\ \hline"):
    """Lignes de tableau ; un filet entre les lignes, aucun après la dernière."""
    lignes = [" & ".join(r) for r in rows]
    return ("\n".join(l + sep for l in lignes[:-1]) + "\n" + lignes[-1] + r" \\") if lignes else ""


def heure(iso):
    """'2026-12-18T14:01:23.000Z' -> '14:01:23'."""
    return str(iso)[11:19]


def offsets(d):
    """{0: 11747, 1: 11077, 2: 11877} -> '{0: 11747, 1: 11077, 2: 11877}' (ordre des partitions)."""
    return "\\{" + ", ".join(f"{k}: {int(v)}" for k, v in sorted(d.items(), key=lambda kv: int(kv[0]))) + "\\}"


v = defaultdict(lambda: MANQUE)          # valeurs -> \newcommand

# ============================================================================== Partie 3 : extrait de explain(True)
explain = lire("explain_jointure.txt")
if explain:
    sans_id = lambda l: re.sub(r"#\d+L?", "", l)                                   # noqa: E731
    couper = lambda l, n=176: l if len(l) <= n else l[:n - 4].rstrip() + " ..."    # noqa: E731
    blocs = re.split(r"^== (.+?) ==$", explain, flags=re.M)
    plans = dict(zip(blocs[1::2], blocs[2::2]))
    # ligne trop longue : on garde le début et la fin (c'est en fin de filtre que se lit le filtre poussé)
    milieu = lambda l, n=176: l if len(l) <= n else l[:n - 62].rstrip() + " ... " + l[-56:]      # noqa: E731
    optimise = [milieu(sans_id(l)) for l in plans["Optimized Logical Plan"].strip().splitlines()]
    physique = plans["Physical Plan"].split("== Initial Plan ==")[0].splitlines()
    garder = ("HashAggregate(", "Exchange hashpartitioning", "BroadcastHashJoin", "SortAggregate(", "FileScan",
              "BroadcastExchange")
    # arbre condensé : un cran d'indentation par opérateur gardé, puis les deux branches de la jointure
    operateurs, branche, rang = [], None, 0
    for ligne in physique:
        nu = re.sub(r"^[\s:+\-]*", "", ligne)
        if not nu.lstrip("*(0123456789) ").startswith(garder):
            continue
        nu = re.sub(r", \[plan_id=\d+\]", "", sans_id(nu)).replace(", ENSURE_REQUIREMENTS", "")
        nu = re.sub(r", output=\[.*$", ")", nu)
        if nu.startswith("FileScan"):
            pousses = re.search(r"PushedFilters: \[.*?(?:\]|\.\.\.)", nu)
            nu = re.sub(r" Batched:.*$", "", nu) + (" ... " + pousses.group(0) if pousses else "")
        if branche is None:                                   # chaîne principale, jusqu'à la jointure
            prefixe = "   " * (rang - 1) + "+- " if rang else ""
            base = "   " * rang
            rang += 1
            if "BroadcastHashJoin" in nu:
                branche, rang = "gauche", 0
        else:
            if nu.startswith("BroadcastExchange"):
                branche, rang = "droite", 0
            tronc = ":" if branche == "gauche" else " "
            prefixe = base + ((":- " if branche == "gauche" else "+- ") if rang == 0
                              else tronc + "  " + "   " * (rang - 1) + "+- ")
            rang += 1
        operateurs.append(couper(prefixe + nu))
    write("explain_extrait.txt", "\n".join(
        ["== Optimized Logical Plan ==  (identifiants #n retirés)"] + optimise +
        ["== Physical Plan ==  AdaptiveSparkPlan isFinalPlan=true — opérateurs principaux, de la racine aux feuilles"] + operateurs))
else:
    write("explain_extrait.txt", "explain_jointure.txt absent")

p2 = charger("partie2_rdd.json")
if p2:
    v["DeuxTopCinq"] = ", ".join(f"{tex(r['merchant_id'])} ({r['nb_paiements_valides']})" for r in p2["top5_commercants"]) \
        + f" paiements validés, tous à {p2['top5_commercants'][0]['ville']}"

# ============================================================================== Partie 4 : sink console
console = lire("partie4_console.log")
morceaux = re.split(r"\n?={100}\n", console)
phases = [(m.strip(), morceaux[i + 1]) for i, m in enumerate(morceaux[:-1]) if m.startswith("PHASE ")]


def lots_de(lettre, lancement=0):
    """Micro-batches d'une phase du journal console : {numéro: lignes du bloc}."""
    corps = [c for t, c in phases if t.startswith(f"PHASE {lettre}")][lancement]
    blocs = re.split(r"(?m)^(?=-{20,}\nBatch: \d+\n)", corps)
    return {int(re.search(r"Batch: (\d+)", b).group(1)): b.strip("\n").splitlines() for b in blocs if "Batch:" in b}


if phases:
    v["QuatreBatchsConsole"] = fr(len(re.findall(r"\nBatch: \d+\n", console)))
    a = lots_de("A")
    write("p4_console_append.txt", "\n".join(a[1][:9] + ["[...]"] + a[2][:3] + a[2][6:9] + ["[...]  only showing top 6 rows"]))
    b = lots_de("B")
    write("p4_console_complete.txt", "\n".join(b[3][1:2] + b[3][3:9] + ["[...]"] + b[4][1:2] + b[4][6:9] + ["[...]"]))

    # phase C du dernier lancement : autour du premier micro-batch où des lignes sont ignorées
    c = lots_de("C", lancement=-1)
    progression = {}
    for numero, bloc in c.items():
        for ligne in bloc:
            m = re.match(r"\[progression\] batch (\d+) .*hors watermark (\d+)", ligne)
            if m:
                progression[int(m.group(1))] = (ligne, int(m.group(2)))
    premier = min((n for n, (_, ignorees) in progression.items() if ignorees > 0 and n > 0), default=None)
    if premier is not None and premier - 1 in c:
        bloc = c[premier - 1]
        donnees = [l for l in bloc if l.startswith("|2")]
        fin_min = min(l.split("|")[2] for l in donnees)
        choisies = [l for l in donnees if l.split("|")[2] != fin_min][:1] + [l for l in donnees if l.split("|")[2] == fin_min][:2]
        extrait = [progression[premier - 2][0]] if premier - 2 in progression else []
        extrait += bloc[:3] + bloc[4:5] + choisies + ["[...]"]
        extrait += [progression[n][0] for n in (premier - 1, premier, premier + 1) if n in progression]
        write("p4_watermark_log.txt", "\n".join(extrait))
        debut_fenetre = datetime.strptime(fin_min.strip(), "%Y-%m-%d %H:%M:%S") - timedelta(minutes=10)
        v["QuatreFenetreFermee"] = f"{debut_fenetre:%H:%M}–{fin_min.strip()[11:16]}"
    else:
        write("p4_watermark_log.txt", "\n".join(l for l, _ in list(progression.values())[-5:]))
else:
    for nom in ("p4_console_append.txt", "p4_console_complete.txt", "p4_watermark_log.txt"):
        write(nom, "journal results/partie4_console.log absent")

p4 = charger("partie4_streaming.json")
if p4:
    bronze = p4["bronze"]
    v["QuatreBronzeMessages"] = fr(bronze["messages"])
    v["QuatreBronzeFichiers"] = fr(bronze["fichiers"])
    v["QuatreBronzeIllisibles"] = "aucun" if not bronze["non_decodables"] else fr(bronze["non_decodables"])
    w = p4["watermark"]
    v["QuatreWmBatchs"] = fr(w["micro_batches"])
    v["QuatreWmSpark"] = fr(w["lignes_ignorees_spark"])
    v["QuatreWmRecalcul"] = fr(w["lignes_ignorees_recalcul"])
    v["QuatreWmEvenements"] = fr(w["evenements_ignores"])
    v["QuatreWmConcordance"] = "oui" if w["concordance"] else "non"
    exemples = p4["exemples_retard"]
    ignore = next((e for e in exemples if e["ignore"]), None)
    garde = next((e for e in exemples if not e["ignore"] and e["retard_min"] >= 13), None)
    for prefixe, e in (("QuatreExIgnore", ignore), ("QuatreExGarde", garde)):
        if e:
            v[prefixe + "Tx"] = tex(e["tx_id"])
            v[prefixe + "Event"] = heure(e["event_time"])
            v[prefixe + "Arrivee"] = heure(e["arrivee"])
            v[prefixe + "Retard"] = fr(e["retard_min"], 1)
            v[prefixe + "Wm"] = heure(e["watermark"])
            v[prefixe + "Fin"] = heure(e["fenetre_fin"])[:5]
    cumul = defaultdict(lambda: [0, 0])
    for r in p4["retards"]:
        libelle = r["retard"].split(". ", 1)[1]
        cumul[libelle][0] += int(r["evenements"])
        cumul[libelle][1] += int(r["ignores"])
    lignes = [[tex(lib).replace("<", "$<$").capitalize(), fr(n), fr(i)] for lib, (n, i) in cumul.items()]
    total = [r"\textbf{Total}", rf"\textbf{{{fr(sum(n for n, _ in cumul.values()))}}}",
             rf"\textbf{{{fr(sum(i for _, i in cumul.values()))}}}"]
    write("table_p4_retards.tex", rows_tex(lignes + [total]))
else:
    write("table_p4_retards.tex", rows_tex([[MANQUE, MANQUE, MANQUE]]))

# ============================================================================== Partie 5 : pipeline
p5 = charger("partie5_pipeline.json")
avant = charger("streaming", "controle_avant_arret.json")
final = charger("streaming", "controle_final.json")
reprise_log = lire("partie5_reprise.log")

REQUETES = [
    ("bronze_transactions_raw", "message brut, partition et offset", r"fichiers JSON (\code{append}, 30 s)"),
    ("silver_transactions_clean", "validation, dédoublonnage, jointure commerçants, \\code{amount\\_band}",
     r"Parquet \code{city=/date=} (\code{append}, 30 s)"),
    ("gold_kpi_city_10min", "fenêtre \\emph{tumbling} de 10 min par ville : nombre, montant",
     r"Delta, \code{MERGE} (\code{update}, 30 s)"),
    ("gold_reject_rate_sliding", "fenêtre \\emph{sliding} 10 min / 5 min par ville : taux de rejet",
     r"Delta, \code{MERGE} (\code{update}, 30 s)"),
    ("gold_device_sessions", "fenêtre de session par appareil (5 min d'inactivité)",
     r"Delta natif (\code{append}, 60 s)"),
]
continuite = {c["requête"]: c for c in p5.get("continuite_offsets", [])}
checkpoints_finaux = (final or {}).get("checkpoints", {})
lignes_sink = {}
if final and p5:
    lignes_sink = {"bronze_transactions_raw": final["bronze"]["lignes"], "silver_transactions_clean": final["silver"]["lignes"],
                   "gold_kpi_city_10min": p5["gold"]["kpi_lignes"], "gold_reject_rate_sliding": p5["gold"]["rejet_lignes"],
                   "gold_device_sessions": p5["gold"]["sessions"]}
write("table_p5_requetes.tex", rows_tex([
    [rf"\code{{{tex(nom)}}}", traitement, sink,
     fr(checkpoints_finaux[nom]["dernier_batch_valide"] + 1) if nom in checkpoints_finaux else MANQUE,
     fr(lignes_sink[nom]) if nom in lignes_sink else MANQUE]
    for nom, traitement, sink in REQUETES]))

if p5:
    v["CinqSilverLignes"] = fr(p5["silver"]["lignes"])
    v["CinqSilverCles"] = fr(p5["silver"]["cles_distinctes"])
    v["CinqSilverPartitions"] = fr(p5["silver"]["partitions"])
    v["CinqKpiLignes"] = fr(p5["gold"]["kpi_lignes"])
    v["CinqRejetLignes"] = fr(p5["gold"]["rejet_lignes"])
    v["CinqSessions"] = fr(p5["gold"]["sessions"])
    v["CinqVersionsKpi"] = fr(p5["delta"]["versions_kpi"])
    coh = p5["coherence_gold_silver"]
    v["CinqCoherence"] = f"{fr(coh['identiques'])} fenêtres sur {fr(coh['fenetres'])}"
    v["CinqFenetres"] = fr(coh["fenetres"])
    ec = p5.get("ecarts_watermark")
    if ec:
        v["CinqRefEvenements"] = fr(ec["evenements_de_reference"])
        v["CinqGoldEvenements"] = fr(ec["evenements_gold"])
        v["CinqAbsentsSilver"] = fr(ec["absents_de_silver"])
        v["CinqRetardMinAbsents"] = fr(ec["retard_minimal_min"], 1)
        v["CinqTardifs"] = fr(ec["en_retard_de_plus_de_10_min"])
        v["CinqTardifsGardes"] = fr(ec["dont_gardes_par_silver"])
        v["CinqHorsBornes"] = fr(ec["fenetres_gold_hors_bornes"] + ec["fenetres_silver_hors_bornes"])
    reprises = p5.get("reprises", [])
    v["CinqNbReprises"] = fr(len(reprises))
    if len(reprises) > 1:
        duree = max(r["interruption_s"] for r in reprises)
        v["CinqArretLong"] = f"{int(duree // 3600)} h {int(duree % 3600 // 60):02d}"
    ruptures = sum(int(c["ruptures d'offsets"]) for c in continuite.values())
    raccords = sum(int(c.get("ruptures raccordées par le checkpoint", 0)) for c in continuite.values())
    absents = [b for c in continuite.values() for b in c.get("micro-batches absents du journal", [])]
    hors_journal = sum(int(c.get("messages hors journal", 0)) for c in continuite.values())
    n_lots = sum(int(c["micro-batches"]) for c in continuite.values())
    v["CinqRuptures"] = fr(ruptures)
    v["CinqLotsJournal"] = fr(n_lots)
    v["CinqLotsHorsJournal"] = fr(len(absents))
    v["CinqMessagesHorsJournal"] = fr(hors_journal)
    v["CinqContinuite"] = ("aucune rupture" if ruptures == 0 else
                           f"{fr(ruptures)} lacune du journal, raccordée par le checkpoint" if ruptures == raccords == 1 else
                           f"{fr(ruptures)} lacunes du journal, dont {fr(raccords)} raccordées par le checkpoint")
    lat = p5.get("latence_silver_s", {})
    if lat:
        v["CinqLatenceMediane"] = fr(lat["bout_en_bout_p50"], 1)
        v["CinqLatenceP"] = fr(lat["bout_en_bout_p95"], 1)

reference = final or avant
if reference:
    v["CinqKafkaMessages"] = fr(reference["kafka"]["messages"])

historique = lire("partie5_describe_history.txt")
if historique:
    lignes = historique.rstrip().splitlines()
    # 5 premières colonnes (la sixième et la durée sortent du cadre), 6 dernières versions
    def couper(ligne, separateur):
        morceaux = ligne.split(separateur)
        return separateur.join(morceaux[:6]) + separateur if len(morceaux) > 6 else ligne
    extrait = [couper(l, "+" if l.startswith("+") else "|") for l in lignes[:9]]
    versions = p5["delta"]["versions_kpi"] if p5 else "?"
    write("p5_describe_history.txt", "\n".join(extrait + [extrait[0], f"[...]  {versions} versions au total"]))
else:
    write("p5_describe_history.txt", "results/partie5_describe_history.txt absent (notebook 05)")

if reprise_log:
    etapes = [e for e in re.split(r"\n(?====== \[)", reprise_log) if e.strip()]
    entete = next(l for l in reprise_log.splitlines() if l.startswith("GROUP"))
    sortie = []
    for motif, commentaire in ((" 4. ", "pipeline arrêté depuis 120 s : le retard (LAG) se creuse"),
                               (" 7. ", "après le redémarrage : le retard est résorbé")):
        etape = next(e for e in etapes if motif in e.splitlines()[0])
        horodatage = re.search(r"\[(\d\d:\d\d:\d\d) UTC\]", etape).group(1)
        groupe = sorted((l for l in etape.splitlines() if l.startswith("sahlpay-")), key=lambda l: int(l.split()[2]))
        sortie += [f"# {horodatage} UTC — {commentaire}"] + ([entete] if not sortie else []) + groupe
    write("p5_consumer_groups.txt", "\n".join(re.sub(r"\s+-\s+-\s+-\s*$", "", re.sub(r"\s+CONSUMER-ID.*$", "", l)) for l in sortie))
    premiers = {m.group(1): m for m in re.finditer(
        r"^(\w+)\s+batch\s+(\d+) \|\s+(\d+) lignes lues \| de (\{.*?\}) à (\{.*?\})$", reprise_log, flags=re.M)}
else:
    write("p5_consumer_groups.txt", "results/partie5_reprise.log absent")
    premiers = {}


def bilan_couches(c):
    b, s = c["bronze"], c["silver"]
    return [f"{fr(b['lignes'])} lignes = {fr(b['couples_partition_offset_distincts'])} couples (partition, offset) distincts "
            f"= messages validés par le checkpoint",
            f"{fr(s['lignes'])} lignes = {fr(s['couples_tx_id_status_distincts'])} couples (\\code{{tx\\_id}}, \\code{{status}}) "
            f"distincts ; {fr(s['doublons_ecartes'])} doublons ou invalides écartés"]


lignes = []
if avant:
    cb, cs = avant["checkpoints"]["bronze_transactions_raw"], avant["checkpoints"]["silver_transactions_clean"]
    lignes.append([f"Avant l'arrêt ({heure(avant['horodatage_utc'])[:5]} UTC)"] + bilan_couches(avant))
    lignes.append(["Checkpoint à l'arrêt",
                   f"batch {cb['dernier_batch_valide']} validé à {offsets(cb['offsets_valides'])}",
                   f"batch {cs['dernier_batch_valide']} validé à {offsets(cs['offsets_valides'])} ; batch "
                   f"{cs['dernier_batch_planifie']} planifié jusqu'à {offsets(cs['offsets_planifies'])}, non validé"])
if premiers:
    def reprise(nom):
        m = premiers[nom]
        return (f"batch {m.group(2)} : {fr(m.group(3))} lignes, de {offsets(json.loads(m.group(4)))} "
                f"à {offsets(json.loads(m.group(5)))}")
    lignes.append([r"\textbf{Reprise} après 120 s d'arrêt", reprise("bronze_transactions_raw"),
                   reprise("silver_transactions_clean") + r" : \textbf{le batch interrompu est rejoué sur la même plage}"])
if final:
    s = final["silver"]
    lignes.append([f"Contrôle final ({heure(final['horodatage_utc'])[:5]} UTC, flux vidé)"] + [
        bilan_couches(final)[0] + f" = {fr(final['kafka']['messages'])} messages Kafka",
        bilan_couches(final)[1] + f" ; {fr(s['absents_de_silver_car_hors_watermark'])} événements hors watermark"])
    v["CinqBronzeFinal"] = fr(final["bronze"]["lignes"])
    v["CinqHorsWatermark"] = fr(s["absents_de_silver_car_hors_watermark"])
write("table_p5_reprise.tex", rows_tex(lignes or [[MANQUE, MANQUE, MANQUE]]))

# ============================================================================== Partie 6 : graphes
p6 = charger("partie6_graphes.json")
if p6:
    g, comp, motifs, seuils, cas = p6["graphe"], p6["comparaison"], p6["motifs"], p6["seuils"], p6["cas_suspects"]
    gx = comp["graphx"]
    v.update({
        "SixSommets": fr(g["sommets"]), "SixAretes": fr(g["aretes"]),
        "SixOrphelines": "aucune" if not g["aretes_orphelines_exclues"] else fr(g["aretes_orphelines_exclues"]),
        "SixPaires": fr(motifs["paires_appareil_partage"]), "SixAppareilsPartages": fr(motifs["appareils_partages"]),
        "SixCycles": fr(motifs["cycles"]), "SixChaines": fr(motifs["chaines_compte_compte_commercant"]),
        "SixComptesTransferts": fr(gx["comptes_graphe_transferts"]), "SixAretesTransferts": fr(gx["aretes_transferts"]),
        "SixComposantes": fr(gx["composantes_connexes"]), "SixPlusGrande": fr(gx["plus_grande_composante"]),
        "SixDureeShell": fr(comp["duree_totale_spark_shell_s"]),
        "SixSeuilAppareil": fr(seuils["comptes_par_appareil"]), "SixSeuilExpediteurs": fr(seuils["expediteurs"]),
        "SixSeuilMontant": fr(seuils["montant_moyen_mad"]),
    })
    expediteurs = {int(k): int(n) for k, n in p6["repartition_expediteurs"].items()}
    v["SixMaxExpNormal"] = fr(max(k for k in expediteurs if k < seuils["expediteurs"]))
    collecteurs = cas["comptes_collecteurs"]
    nombres = [str(c["nb_expediteurs"]) for c in collecteurs]
    v["SixExpCollecteurs"] = ", ".join(nombres[:-1]) + " et " + nombres[-1] if len(nombres) > 1 else nombres[0]

    evaluation = p6["evaluation"]
    injectes = sum(e["injectés"] for e in evaluation)
    retrouves = sum(e["retrouvés"] for e in evaluation)
    signales = sum(e["signalés"] for e in evaluation)
    par_type = {e["anomalie"]: e for e in evaluation}
    v.update({
        "SixInjectes": fr(injectes), "SixRetrouves": fr(retrouves),
        "SixRappel": fr(retrouves / injectes, 2), "SixPrecision": fr(retrouves / signales, 2),
        "SixInjAppareils": fr(par_type["appareil partagé"]["injectés"]),
        "SixInjCycles": fr(par_type["transfert circulaire"]["injectés"]),
        "SixInjCollecteurs": fr(par_type["compte collecteur"]["injectés"]),
        "SixNbCas": fr(sum(len(c) for c in cas.values())),
    })
    sensibilite = {int(s["seuil expéditeurs"]): s for s in p6["sensibilite_collecteurs"]}
    v["SixFpTrois"] = fr(sensibilite[3]["faux positifs"])
    v["SixFpCinq"] = fr(sensibilite[5]["faux positifs"])
    v["SixFpTroisMontant"] = fr(sensibilite[3]["faux positifs (avec montant)"])
    v["SixFpCinqMontant"] = fr(sensibilite[5]["faux positifs (avec montant)"])
    sans_fp = [k for k in sorted(sensibilite) if sensibilite[k]["faux positifs"] == 0]
    v["SixSeuilSansFp"] = fr(sans_fp[0]) if sans_fp else MANQUE
    # estimation des faux positifs : ce que signalerait chaque seuil d'expéditeurs distincts
    lignes_seuil = []
    for k in [k for k in (3, 4, 5, 8, int(seuils["expediteurs"])) if k in sensibilite]:
        s = sensibilite[k]
        cellules = [rf"$\ge$ {k}" + (" (retenu)" if k == seuils["expediteurs"] else ""), fr(s["signalés"]),
                    fr(s["faux positifs"]), fr(s["faux positifs (avec montant)"])]
        if k == seuils["expediteurs"]:
            cellules = [rf"\textbf{{{c}}}" for c in cellules]
        lignes_seuil.append(" & ".join(cellules))
    write("table_p6_sensibilite.tex", " \\\\ \\hline\n".join(lignes_seuil) + " \\\\\n")

    # modèle du graphe (TikZ)
    relations = {r["relationship"]: r for r in g["aretes_par_relation"]}
    types = g["sommets_par_type"]
    write("fig_modele_graphe.tex", rf"""
\begin{{tikzpicture}}[font=\scriptsize,
  som/.style={{circle,draw=#1,fill=#1!13,line width=0.9pt,minimum size=16mm,align=center,inner sep=0pt,text=ink}},
  rel/.style={{-{{Stealth[length=2.3mm,width=1.7mm]}},line width=0.75pt,draw=emsigray!80}},
  et/.style={{font=\scriptsize,text=muted,align=center,inner sep=2pt}}]
  \node[som=gwallet] (w) at (0,0) {{\textbf{{compte}}\\{fr(types['wallet'])}}};
  \node[som=gdevice] (d) at (4.15,1.12) {{\textbf{{appareil}}\\{fr(types['device'])}}};
  \node[som=gmerchant] (m) at (4.15,-1.12) {{\textbf{{commerçant}}\\{fr(types['merchant'])}}};
  \draw[rel] (w) -- node[et,above,sloped] {{\code{{USES\_DEVICE}} · {fr(relations['USES_DEVICE']['aretes'])}}} (d);
  \draw[rel] (w) -- node[et,below,sloped] {{\code{{PAYS}} · {fr(relations['PAYS']['aretes'])}}} (m);
  \draw[rel] (w) to[out=125,in=55,looseness=5.2] node[et,above] {{\code{{TRANSFERS\_TO}} · {fr(relations['TRANSFERS_TO']['aretes'])}}} (w);
\end{{tikzpicture}}""")

    def nb_comptes(n):
        return f"{fr(n)} compte{'s' if n > 1 else ''}"

    centraux = comp.get("comptes_centraux", [])
    write("table_p6_pagerank.tex", rows_tex(
        [[rf"\code{{{tex(c['id'])}}}", fr(c["pagerank"], 2), nb_comptes(c["recus_de"]), nb_comptes(c["emis_vers"]),
          fr(c["taille_composante"])] for c in centraux[:5]] or [[MANQUE] * 5]))

    temps = {t["calcul"]: t for t in comp["temps"]}
    cle = lambda t, moteur: next(val for k, val in t.items() if k.startswith(moteur))      # noqa: E731
    duree = lambda calculs, moteur: fr(sum(float(cle(temps[c], moteur)) for c in calculs), 2) + r"\,s"   # noqa: E731
    mantisse, exposant = f"{comp['ecart_max_pagerank']:.0e}".split("e")
    write("table_p6_comparaison.tex", rows_tex([
        ["Degrés (total, entrant, sortant)",
         rf"\textbf{{identiques pour {fr(comp['degres_identiques'])} comptes sur {fr(comp['comptes_compares'])}}}",
         duree(["degrees", "inDegrees", "outDegrees"], "GraphFrames"), duree(["degrees", "inDegrees", "outDegrees"], "GraphX")],
        ["Composantes connexes",
         f"{fr(comp['composantes_graphframes'])} et {fr(comp['composantes_graphx'])} composantes, "
         + ("mêmes ensembles de comptes" if comp["memes_composantes"] else "ensembles différents"),
         duree(["connectedComponents"], "GraphFrames"), duree(["connectedComponents"], "GraphX")],
        [r"PageRank (tolérance $10^{-4}$)",
         rf"écart maximal ${mantisse} \times 10^{{{int(exposant)}}}$, {comp['top10_pagerank_commun']} comptes communs dans les 10 premiers",
         duree(["pageRank(tol=1e-4)"], "GraphFrames"), duree(["pageRank(tol=1e-4)"], "GraphX")],
    ]))

    def secondes(calculs, moteur):
        return sum(float(cle(temps[c], moteur)) for c in calculs)

    def lecture(calculs, libelle):
        gf, gx = secondes(calculs, "GraphFrames"), secondes(calculs, "GraphX")
        rapide, lent = ("GraphX", "GraphFrames") if gx < gf else ("GraphFrames", "GraphX")
        return (f"{rapide} est plus rapide {libelle} ({fr(min(gf, gx), 1)} s contre {fr(max(gf, gx), 1)} s pour {lent})", rapide)

    phrase_degres, rapide_degres = lecture(["degrees", "inDegrees", "outDegrees"], "sur les trois calculs de degrés")
    phrase_iter, rapide_iter = lecture(["connectedComponents", "pageRank(tol=1e-4)"], "sur les deux algorithmes itératifs")
    v["SixLectureTemps"] = (f"{phrase_degres} ; {phrase_iter}" if rapide_degres != rapide_iter
                            else f"{phrase_degres} et sur les deux algorithmes itératifs")

    def injectes_sur(liste):
        return f"{sum(bool(c['scenario_injecte']) for c in liste)} sur {len(liste)}"

    fleche = r" $\rightarrow$ "
    composantes = {int(k): int(n) for k, n in p6["repartition_composantes_comptes_appareils"].items()}
    seuls, total_composantes = composantes.get(1, 0), sum(composantes.values())
    grappes = cas["composantes_comptes_appareils"]
    write("table_p6_suspects.tex", rows_tex([
        ["Appareil partagé",
         ", ".join(rf"\code{{{tex(a['device_id'])}}} ({a['nb_comptes']} comptes)" for a in cas["appareils_partages"]),
         rf"$\ge$ {seuils['comptes_par_appareil']} comptes par appareil",
         f"{fr(seuls)} des {fr(total_composantes)} groupes comptes–appareils ne comptent qu'un seul compte",
         injectes_sur(cas["appareils_partages"])],
        ["Transfert circulaire",
         " ; ".join(rf"\code{{{tex(c['compte_a'])}}}{fleche}\code{{{tex(c['compte_b'])}}}{fleche}\code{{{tex(c['compte_c'])}}} "
                    rf"({c['nb_tours']} tours, {fr(c['montant_total_mad'])} MAD)" for c in cas["transferts_circulaires"]),
         rf"$\ge$ {seuils['tours_cycle']} tour complet",
         "les mêmes fonds reviennent plusieurs fois à leur point de départ",
         injectes_sur(cas["transferts_circulaires"])],
        ["Compte collecteur",
         ", ".join(rf"\code{{{tex(c['id'])}}} ({c['nb_expediteurs']} expéditeurs, {fr(c['montant_moyen_mad'])} MAD en moyenne)"
                   if i == 0 else rf"\code{{{tex(c['id'])}}} ({c['nb_expediteurs']}, {fr(c['montant_moyen_mad'])} MAD)"
                   for i, c in enumerate(collecteurs)),
         rf"$\ge$ {seuils['expediteurs']} expéditeurs, moyenne $\le$ {fr(seuils['montant_moyen_mad'])} MAD",
         f"aucun autre compte ne reçoit de plus de {v['SixMaxExpNormal']} expéditeurs distincts",
         injectes_sur(collecteurs)],
        ["Grappe de comptes",
         "composantes de " + " et ".join(str(c["nb_comptes"]) for c in grappes) + " comptes reliés par des appareils communs",
         rf"$\ge$ {seuils['comptes_par_composante']} comptes par composante",
         r"recoupe les appareils partagés par un autre calcul (\code{connectedComponents})",
         injectes_sur(grappes)],
    ]))
else:
    for nom in ("fig_modele_graphe.tex", "table_p6_pagerank.tex", "table_p6_comparaison.tex", "table_p6_suspects.tex",
                "table_p6_sensibilite.tex"):
        write(nom, MANQUE)

# ============================================================================== inventaire du lake
inventaire = lire("mc_ls_lake_final.txt") or lire("mc_ls_lake.txt")
UNITES = {"B": 1, "KiB": 1024, "MiB": 1024 ** 2, "GiB": 1024 ** 3}
DOSSIERS = [
    (r"^bronze/history/", "bronze/history/", "historique JSON du Jalon 1"),
    (r"^bronze/merchants/", "bronze/merchants/", "référentiel des commerçants"),
    (r"^bronze/transactions_raw/", "bronze/transactions_raw/ingest_date=.../", "flux brut JSON + _spark_metadata (Parties 4-5)"),
    (r"^silver/transactions_history/", "silver/transactions_history/city=.../", "Parquet nettoyé du Jalon 1"),
    (r"^silver/transactions_clean/", "silver/transactions_clean/city=.../date=.../", "Parquet nettoyé et enrichi (Partie 5)"),
    (r"^silver/graph/", "silver/graph/{vertices,edges}/", "sommets et arêtes du graphe (Partie 6)"),
    (r"^gold/kpi_city_10min/", "gold/kpi_city_10min/", "Delta : KPI par ville, fenêtres de 10 min"),
    (r"^gold/reject_rate_city_sliding/", "gold/reject_rate_city_sliding/", "Delta : taux de rejet glissant"),
    (r"^gold/device_sessions/", "gold/device_sessions/", "Delta : sessions par appareil"),
    (r"^gold/graph_analysis/", "gold/graph_analysis/anomaly_type=.../", "Parquet : cas inhabituels (Partie 6)"),
    (r"^gold/graphx_wallet_metrics/", "gold/graphx_wallet_metrics/", "Parquet : degrés, composantes, PageRank (GraphX)"),
    (r"^checkpoints/", "checkpoints/<requête>/{offsets,commits,state,sources}/", "checkpoints des 5 requêtes"),
]


def taille(octets):
    return f"{octets / 1024 ** 2:.1f} Mio".replace(".", ",") if octets >= 1024 ** 2 else f"{octets / 1024:.0f} Kio"


if inventaire:
    objets = []
    for ligne in inventaire.splitlines():
        m = re.match(r"\[(.+?)\]\s+([\d.]+)(B|KiB|MiB|GiB)\s+\S+\s+(.+)$", ligne.strip())
        if m:
            objets.append((m.group(4), float(m.group(2)) * UNITES[m.group(3)], ligne.strip()))
    sortie = [f"$ docker compose run --rm mc ls --recursive local/lake/      # {len(objets)} objets, "
              f"{taille(sum(o[1] for o in objets))} — résumé par dossier :"]
    autres = list(objets)
    for motif, libelle, role in DOSSIERS:
        groupe = [o for o in objets if re.match(motif, o[0])]
        autres = [o for o in autres if not re.match(motif, o[0])]
        if groupe:
            sortie.append(f"{libelle:<56}{len(groupe):>6} objet{'s' if len(groupe) > 1 else ' '} "
                          f"{taille(sum(o[1] for o in groupe)):>10}   {role}")
    if autres:
        sortie.append(f"{'(autres)':<56}{len(autres):>6} objets {taille(sum(o[1] for o in autres)):>10}")
    exemples = [next((o[2] for o in objets if re.match(motif, o[0]) and o[0].endswith(suffixe)), None)
                for motif, suffixe in ((r"^bronze/transactions_raw/ingest_date", ".json"),
                                       (r"^silver/transactions_clean/city=Casablanca", ".parquet"),
                                       (r"^gold/kpi_city_10min/_delta_log", ".json"),
                                       (r"^gold/graph_analysis/anomaly_type", ".parquet"))]
    # quatre lignes brutes de la commande ; l'identifiant unique des fichiers Spark est abrégé pour tenir sur la ligne
    sortie.append("# quatre des objets listés (identifiant unique <uuid> des fichiers Spark abrégé) :")
    sortie += [re.sub(r"(part-\d{5})-[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}", r"\1-<uuid>", e) for e in exemples if e]
    write("mc_ls_final.txt", "\n".join(sortie))
    v["LakeObjets"] = fr(len(objets))
else:
    write("mc_ls_final.txt", "results/mc_ls_lake_final.txt absent")

# ============================================================================== graphique UDF (colonne étroite)
graphique = (GEN / "chart_udf.tex").read_text(encoding="utf-8")
write("chart_udf_final.tex", "\n".join(
    l for l in graphique.splitlines()
    if not (l.startswith(r"\node[charttick]") and re.search(r"\{(0\{,\}25|0\{,\}75|1\{,\}25)\\,s\}", l))))

# ============================================================================== valeurs
MACROS = """DeuxTopCinq QuatreBatchsConsole QuatreBronzeMessages QuatreBronzeFichiers QuatreBronzeIllisibles QuatreFenetreFermee
QuatreExIgnoreTx QuatreExIgnoreEvent QuatreExIgnoreArrivee QuatreExIgnoreRetard QuatreExIgnoreWm QuatreExIgnoreFin
QuatreExGardeTx QuatreExGardeEvent QuatreExGardeArrivee QuatreExGardeRetard QuatreExGardeWm QuatreExGardeFin
QuatreWmBatchs QuatreWmSpark QuatreWmRecalcul QuatreWmEvenements QuatreWmConcordance
CinqKafkaMessages CinqSilverLignes CinqSilverCles CinqSilverPartitions CinqKpiLignes CinqRejetLignes CinqSessions
CinqVersionsKpi CinqCoherence CinqNbReprises CinqRuptures CinqContinuite CinqLatenceMediane CinqLatenceP CinqBronzeFinal
CinqHorsWatermark CinqFenetres CinqRefEvenements CinqGoldEvenements CinqAbsentsSilver CinqRetardMinAbsents CinqTardifs
CinqTardifsGardes CinqHorsBornes CinqArretLong CinqLotsJournal CinqLotsHorsJournal CinqMessagesHorsJournal
SixSommets SixAretes SixOrphelines SixPaires SixAppareilsPartages SixCycles SixChaines SixMaxExpNormal SixExpCollecteurs
SixComptesTransferts SixAretesTransferts SixComposantes SixPlusGrande SixDureeShell SixSeuilAppareil SixSeuilExpediteurs
SixSeuilMontant SixInjectes SixRetrouves SixRappel SixPrecision SixInjAppareils SixInjCycles SixInjCollecteurs SixNbCas
SixFpTrois SixFpCinq SixFpTroisMontant SixFpCinqMontant SixSeuilSansFp SixLectureTemps LakeObjets""".split()
write("values_final.tex", "\n".join(f"\\newcommand{{\\{k}}}{{{v[k]}}}" for k in MACROS))
manquantes = [k for k in MACROS if v[k] == MANQUE]
print("Fragments du rapport final générés dans", GEN)
print("Valeurs encore manquantes :", ", ".join(manquantes) if manquantes else "aucune")
