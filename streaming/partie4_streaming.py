# -*- coding: utf-8 -*-
"""
Partie 4 — Structured Streaming depuis Kafka.

Le générateur publie en continu (`producer.py --mode kafka --rate 20`) ; ce script lit le topic
`transactions` et enchaîne trois démonstrations dans le sink console, pendant que le flux brut est
écrit en parallèle dans la couche Bronze :

  phase A  flux brut décodé                       sink console, outputMode("append")
  phase B  nombre de transactions par ville et par statut   sink console, outputMode("complete")
  phase C  même comptage par fenêtre de 10 minutes avec un watermark de 10 minutes
                                                  sink console, outputMode("update")
  en continu  flux brut JSON -> lake/bronze/transactions_raw/ (checkpoint dédié)

Lancement (le journal du sink console est conservé dans results/) :

    docker compose exec jupyter spark-submit streaming/partie4_streaming.py \
        > results/partie4_console.log

Les phases sont enchaînées, et non simultanées, pour que les numéros « Batch: n » du sink console
ne se mélangent pas dans le journal.
"""
from __future__ import annotations

import argparse
import json
import sys
import time

from pyspark.sql import functions as F

from commun import (RESULTATS, WATERMARK, COLONNES_TX, JournalProgression, creer_session, decoder,
                    demarrer_bronze, lire_kafka, resume_requete)


def titre(texte: str) -> None:
    print("\n" + "=" * 100, flush=True)
    print(texte, flush=True)
    print("=" * 100, flush=True)


def attendre(requete, secondes: float) -> None:
    """Laisse tourner la requête `secondes` secondes, puis l'arrête proprement."""
    fin = time.time() + secondes
    while time.time() < fin and requete.isActive:
        time.sleep(1)
    if requete.exception() is not None:
        raise requete.exception()
    requete.stop()
    sys.stdout.flush()


def main() -> None:
    p = argparse.ArgumentParser(description="Partie 4 : Structured Streaming depuis Kafka")
    p.add_argument("--duree-brut", type=float, default=75, help="durée de la phase A (s)")
    p.add_argument("--duree-complete", type=float, default=90, help="durée de la phase B (s)")
    p.add_argument("--duree-watermark", type=float, default=150, help="durée de la phase C (s)")
    p.add_argument("--phases", default="A,B,C", help="phases à exécuter, ex. C")
    p.add_argument("--depart", default="earliest", choices=["earliest", "latest"],
                   help="offsets de départ des requêtes console (sans checkpoint durable)")
    p.add_argument("--sans-bronze", action="store_true", help="ne pas (re)lancer l'écriture Bronze")
    args = p.parse_args()
    phases = {x.strip().upper() for x in args.phases.split(",")}

    spark = creer_session("SahlPay-P4-Streaming")
    spark.sparkContext.setLogLevel("WARN")
    spark.streams.addListener(JournalProgression(RESULTATS / "partie4_progress.jsonl"))
    titre(f"Partie 4 — Structured Streaming | Spark {spark.version} | {spark.sparkContext.master} | "
          f"application {spark.sparkContext.applicationId}")

    # 1-2. Lecture du topic et décodage : `value` (octets) -> colonnes typées avec from_json
    evenements = decoder(lire_kafka(spark, depart=args.depart))
    print("Flux en continu (table infinie) :", evenements.isStreaming)
    evenements.printSchema()

    # 4. En parallèle : flux brut JSON dans la couche Bronze, avec son propre checkpoint
    bronze = None if args.sans_bronze else demarrer_bronze(spark)
    if bronze is not None:
        print(f"Requête '{bronze.name}' démarrée : Kafka -> lake/bronze/transactions_raw/ "
              f"(checkpoint lake/checkpoints/bronze_transactions_raw)")

    # 3. Flux brut dans le sink console, mode append : seules les nouvelles lignes sont émises
    if "A" in phases:
        titre("PHASE A — flux brut décodé | sink console | outputMode(append) | micro-batch de 15 s")
        attendre(
            evenements.select(*COLONNES_TX)
            .writeStream.queryName("p4_console_brut")
            .format("console").outputMode("append")
            .option("truncate", "false").option("numRows", 6)
            .trigger(processingTime="15 seconds")
            .start(),
            args.duree_brut)

    # 5. Agrégation sans fenêtre, mode complete : toute la table de résultat est réémise à chaque fois
    if "B" in phases:
        titre("PHASE B — transactions par ville et par statut | sink console | outputMode(complete) | 20 s")
        attendre(
            evenements.groupBy("city", "status").count()
            .orderBy(F.desc("count"))
            .writeStream.queryName("p4_console_ville_statut")
            .format("console").outputMode("complete")
            .option("truncate", "false").option("numRows", 10)
            .trigger(processingTime="20 seconds")
            .start(),
            args.duree_complete)

    # 6. Watermark de 10 minutes sur event_time + fenêtre de 10 minutes, mode update :
    #    seules les fenêtres modifiées par le micro-batch sont émises ; un événement dont
    #    event_time < watermark (= plus grand event_time déjà vu - 10 min) est ignoré.
    if "C" in phases:
        titre(f"PHASE C — fenêtres de 10 min par ville, watermark {WATERMARK} | sink console | "
              f"outputMode(update) | 20 s")
        requete = (
            evenements
            .withWatermark("event_time", WATERMARK)
            .groupBy(F.window("event_time", "10 minutes"), "city")
            .count()
            .select(F.col("window.start").alias("fenetre_debut"),
                    F.col("window.end").alias("fenetre_fin"), "city", "count")
            .writeStream.queryName("p4_console_watermark")
            .format("console").outputMode("update")
            .option("truncate", "false").option("numRows", 8)
            .trigger(processingTime="20 seconds")
            .start())
        fin = time.time() + args.duree_watermark
        dernier_lot = -1
        while time.time() < fin and requete.isActive:
            time.sleep(2)
            lot = requete.lastProgress
            if lot and lot["batchId"] != dernier_lot:
                dernier_lot = lot["batchId"]
                etat = (lot.get("stateOperators") or [{}])[0]
                temps = lot.get("eventTime", {})
                print(f"[progression] batch {lot['batchId']} | lignes lues {lot['numInputRows']} | "
                      f"event_time max {temps.get('max')} | watermark {temps.get('watermark')} | "
                      f"fenêtres en mémoire {etat.get('numRowsTotal')} | "
                      f"lignes ignorées car hors watermark {etat.get('numRowsDroppedByWatermark')}",
                      flush=True)
        requete.stop()

    titre("Synthèse")
    if bronze is not None:
        # Pas de processAllAvailable() ici : avec un générateur qui publie sans arrêt, il reste
        # toujours des données à lire et l'appel ne rendrait jamais la main.
        print(json.dumps(resume_requete(bronze), ensure_ascii=False, indent=2))
        bronze.stop()
    spark.stop()


if __name__ == "__main__":
    main()
