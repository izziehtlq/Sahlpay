# -*- coding: utf-8 -*-
"""
Partie 5 — Contrôles de cohérence du pipeline (offsets, pertes, doublons).

À lancer quand le pipeline est arrêté (le cluster est alors libre) :

    docker compose exec jupyter spark-submit streaming/controle_reprise.py --etiquette avant_arret

Le script compare trois sources indépendantes :
  1. Kafka          : offsets de fin de chaque partition (ce qui a été publié) ;
  2. les checkpoints : dernier micro-batch planifié (offsets/) et dernier validé (commits/) ;
  3. le data lake    : lignes réellement présentes en Bronze, Silver et Gold.

Pas de perte    : chaque offset Kafka validé par le checkpoint Bronze est présent une fois en Bronze.
Pas de doublon  : (partition, offset) est unique en Bronze, (tx_id, status) est unique en Silver.
"""
from __future__ import annotations

import argparse
import json
import time

from pyspark.sql import functions as F

from commun import (BRONZE_RAW, CHECKPOINTS, GOLD_KPI, GOLD_REJET, GOLD_SESSIONS, KAFKA_BOOTSTRAP,
                    RESULTATS, SCHEMA_TX, SILVER_CLEAN, TOPIC, creer_session, est_valide)

REQUETES = ["bronze_transactions_raw", "silver_transactions_clean", "gold_kpi_city_10min",
            "gold_reject_rate_sliding", "gold_device_sessions"]


def etat_checkpoint(spark, requete: str) -> dict | None:
    """Dernier batch planifié (offsets/) et dernier batch validé (commits/) d'une requête."""
    jvm, conf = spark._jvm, spark._jsc.hadoopConfiguration()
    racine = jvm.org.apache.hadoop.fs.Path(f"{CHECKPOINTS}/{requete}")
    fs = racine.getFileSystem(conf)
    if not fs.exists(racine):
        return None

    def numeros(dossier: str) -> list:
        chemin = jvm.org.apache.hadoop.fs.Path(racine, dossier)
        if not fs.exists(chemin):
            return []
        return sorted(int(s.getPath().getName()) for s in fs.listStatus(chemin)
                      if s.getPath().getName().isdigit())

    def offsets(numero: int) -> dict:
        lignes = [r.value for r in spark.read.text(f"{CHECKPOINTS}/{requete}/offsets/{numero}").collect()]
        positions = next(json.loads(l) for l in lignes if l.startswith('{"' + TOPIC + '"'))
        return {int(p): int(o) for p, o in sorted(positions[TOPIC].items())}

    planifies, valides = numeros("offsets"), numeros("commits")
    etat = {"dernier_batch_planifie": planifies[-1] if planifies else None,
            "dernier_batch_valide": valides[-1] if valides else None}
    if planifies:
        etat["offsets_planifies"] = offsets(planifies[-1])
    if valides:
        etat["offsets_valides"] = offsets(valides[-1])
        etat["messages_valides"] = sum(etat["offsets_valides"].values())
    etat["batch_en_cours_a_rejouer"] = bool(planifies and (not valides or planifies[-1] > valides[-1]))
    return etat


def main() -> None:
    p = argparse.ArgumentParser(description="Contrôles de cohérence du pipeline")
    p.add_argument("--etiquette", default="controle", help="suffixe du fichier de résultat")
    args = p.parse_args()

    spark = creer_session(f"SahlPay-P5-Controle-{args.etiquette}", partitions_shuffle=8,
                          journal_evenements=False)
    spark.sparkContext.setLogLevel("WARN")
    t0 = time.time()
    bilan: dict = {"etiquette": args.etiquette,
                   "horodatage_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}

    # 1. Kafka : ce qui a été publié (lecture batch du topic entier)
    kafka = (spark.read.format("kafka")
             .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP).option("subscribe", TOPIC)
             .option("startingOffsets", "earliest").option("endingOffsets", "latest").load()
             .select("partition", "offset", F.col("value").cast("string").alias("value")).cache())
    par_partition = {r["partition"]: r["fin"] for r in
                     kafka.groupBy("partition").agg((F.max("offset") + 1).alias("fin")).collect()}
    bilan["kafka"] = {"offsets_fin": dict(sorted(par_partition.items())),
                      "messages": kafka.count()}

    # 2. Checkpoints : où en est chaque requête
    bilan["checkpoints"] = {r: etat_checkpoint(spark, r) for r in REQUETES}

    # 3. Data lake
    cp_bronze = bilan["checkpoints"].get("bronze_transactions_raw") or {}
    bronze = spark.read.json(BRONZE_RAW, schema="value STRING, topic STRING, `partition` INT, "
                                               "`offset` BIGINT, kafka_timestamp TIMESTAMP").cache()
    n_bronze = bronze.count()
    bilan["bronze"] = {
        "lignes": n_bronze,
        "couples_partition_offset_distincts": bronze.select("partition", "offset").distinct().count(),
        "offsets_fin": {r["partition"]: r["fin"] for r in
                        bronze.groupBy("partition").agg((F.max("offset") + 1).alias("fin"))
                        .orderBy("partition").collect()},
        "messages_valides_par_le_checkpoint": cp_bronze.get("messages_valides"),
    }
    # Sans doublon : (partition, offset) unique. Sans perte : offsets contigus depuis 0 dans chaque
    # partition, jusqu'à la position enregistrée par le checkpoint. Si l'arrêt a interrompu un batch
    # entre l'écriture des fichiers et celle de commits/, Bronze est aligné sur les offsets planifiés :
    # au redémarrage le batch est rejoué et le sink fichier l'ignore (même batchId dans _spark_metadata).
    fin_bronze = {int(p): int(o) for p, o in bilan["bronze"]["offsets_fin"].items()}
    bilan["bronze"]["offsets_contigus"] = n_bronze == sum(fin_bronze.values())
    bilan["bronze"]["aligne_sur"] = ("offsets_valides" if fin_bronze == cp_bronze.get("offsets_valides")
                                     else "offsets_planifies" if fin_bronze == cp_bronze.get("offsets_planifies")
                                     else None)
    bilan["bronze"]["sans_perte_ni_doublon"] = bool(
        n_bronze == bilan["bronze"]["couples_partition_offset_distincts"]
        and bilan["bronze"]["offsets_contigus"] and bilan["bronze"]["aligne_sur"])

    silver = spark.read.parquet(SILVER_CLEAN)
    n_silver = silver.count()
    cles_silver = silver.select("tx_id", "status").distinct().count()
    # Référence batch : mêmes règles appliquées aux messages Kafka déjà validés par le checkpoint Silver
    cp_silver = (bilan["checkpoints"].get("silver_transactions_clean") or {}).get("offsets_valides", {})
    if cp_silver:
        condition = None
        for partition, fin in cp_silver.items():
            c = (F.col("partition") == partition) & (F.col("offset") < fin)
            condition = c if condition is None else (condition | c)
        lus = kafka.filter(condition).withColumn("tx", F.from_json("value", SCHEMA_TX)).select("tx.*")
        n_lus = lus.count()
        attendus = lus.filter(est_valide()).select("tx_id", "status").distinct()
        n_attendus = attendus.count()
        manquants = attendus.join(silver.select("tx_id", "status").distinct(), ["tx_id", "status"], "left_anti")
        n_manquants = manquants.count()
    else:
        n_lus = n_attendus = n_manquants = None
    bilan["silver"] = {
        "lignes": n_silver,
        "couples_tx_id_status_distincts": cles_silver,
        "sans_doublon": n_silver == cles_silver,
        "messages_kafka_lus_par_silver": n_lus,
        "evenements_distincts_valides_attendus": n_attendus,
        "absents_de_silver_car_hors_watermark": n_manquants,
        "doublons_ecartes": (n_lus - n_attendus) if n_lus is not None else None,
    }

    for nom, chemin in [("gold_kpi_city_10min", GOLD_KPI), ("gold_reject_rate_sliding", GOLD_REJET),
                        ("gold_device_sessions", GOLD_SESSIONS)]:
        try:
            table = spark.read.format("delta").load(chemin)
            historique = spark.sql(f"DESCRIBE HISTORY delta.`{chemin}`")
            bilan[nom] = {"lignes": table.count(),
                          "version_delta": historique.agg(F.max("version")).first()[0]}
            if nom == "gold_kpi_city_10min":
                cles = table.select("city", "window_start").distinct().count()
                bilan[nom].update({"cles_ville_fenetre_distinctes": cles,
                                   "sans_doublon": cles == bilan[nom]["lignes"],
                                   "evenements_agreges": table.agg(F.sum("nb_evenements")).first()[0]})
        except Exception as exc:                        # table pas encore créée
            bilan[nom] = {"erreur": str(exc).splitlines()[0][:200]}

    bilan["duree_controle_s"] = round(time.time() - t0, 1)
    RESULTATS.mkdir(parents=True, exist_ok=True)
    sortie = RESULTATS / f"controle_{args.etiquette}.json"
    sortie.write_text(json.dumps(bilan, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")

    def n(valeur) -> str:
        return f"{valeur:,}".replace(",", " ") if isinstance(valeur, int) else str(valeur)

    cp = bilan["checkpoints"]
    b, s, g = bilan["bronze"], bilan["silver"], bilan.get("gold_kpi_city_10min", {})
    print(f"\n--- Bilan « {args.etiquette} » ({bilan['horodatage_utc']}) ---")
    print(f"Kafka             : {n(bilan['kafka']['messages'])} messages publiés, "
          f"offsets de fin {bilan['kafka']['offsets_fin']}")
    for requete in REQUETES:
        e = cp.get(requete)
        if e:
            rejouer = " | batch planifié non validé : il sera rejoué" if e["batch_en_cours_a_rejouer"] else ""
            print(f"Checkpoint {requete:<26}: batch {e['dernier_batch_valide']} validé, "
                  f"offsets {e.get('offsets_valides')}{rejouer}")
    print(f"Bronze            : {n(b['lignes'])} lignes, {n(b['couples_partition_offset_distincts'])} "
          f"(partition, offset) distincts, offsets de fin {b['offsets_fin']} (alignés sur {b['aligne_sur']} "
          f"du checkpoint) -> sans perte ni doublon : {b['sans_perte_ni_doublon']}")
    print(f"Silver            : {n(s['lignes'])} lignes, {n(s['couples_tx_id_status_distincts'])} "
          f"(tx_id, status) distincts -> sans doublon : {s['sans_doublon']}")
    print(f"                    {n(s['messages_kafka_lus_par_silver'])} messages lus = "
          f"{n(s['evenements_distincts_valides_attendus'])} événements distincts "
          f"+ {n(s['doublons_ecartes'])} doublons ou invalides écartés ; "
          f"{n(s['absents_de_silver_car_hors_watermark'])} absents de Silver (arrivés hors watermark)")
    print(f"Gold KPI 10 min   : {n(g.get('lignes'))} lignes, {n(g.get('cles_ville_fenetre_distinctes'))} "
          f"(ville, fenêtre) distinctes, version Delta {g.get('version_delta')}")
    print(f"Bilan complet : {sortie} ({bilan['duree_controle_s']} s)")
    spark.stop()


if __name__ == "__main__":
    main()
