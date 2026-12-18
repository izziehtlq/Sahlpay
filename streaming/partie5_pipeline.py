# -*- coding: utf-8 -*-
"""
Partie 5 — Pipeline de production Spark–Kafka (driver longue durée).

Cinq requêtes Structured Streaming indépendantes, chacune avec son checkpoint dans
lake/checkpoints/ : arrêtées puis relancées, elles reprennent exactement à leur dernier offset.

  Kafka ─► bronze_transactions_raw    JSON brut                       bronze/transactions_raw/
        ─► silver_transactions_clean  Parquet dédoublonné, enrichi    silver/transactions_clean/  (city, date)
        ─► gold_kpi_city_10min        fenêtre tumbling de 10 min      gold/kpi_city_10min/        (Delta, MERGE)
        ─► gold_reject_rate_sliding   fenêtre sliding 10 min / 5 min  gold/reject_rate_city_sliding/ (Delta, MERGE)
        ─► gold_device_sessions       fenêtre de session (5 min)      gold/device_sessions/       (Delta, append)

Garantie exactly-once de bout en bout :
  * source rejouable : Kafka conserve les messages, on peut relire n'importe quelle plage d'offsets ;
  * checkpoint : la plage d'offsets de chaque micro-batch est écrite AVANT le traitement (offsets/),
    puis validée APRÈS l'écriture (commits/) ; l'état des fenêtres y est versionné ;
  * sinks idempotents ou transactionnels : le sink fichier Parquet tient un journal _spark_metadata,
    le sink Delta enregistre (identifiant de requête, numéro de batch) dans son journal de
    transactions, et les MERGE sont des « upserts » sur la clé (ville, fenêtre) : rejouer un
    micro-batch redonne exactement le même résultat.

Lancement (service Docker dédié, relancé automatiquement en cas de panne) :

    docker compose --profile stream up -d producer pipeline
"""
from __future__ import annotations

import argparse
import sys

from pyspark.sql import DataFrame, functions as F

from commun import (CHECKPOINTS, GOLD_KPI, GOLD_REJET, GOLD_SESSIONS, RESULTATS, SILVER_CLEAN,
                    JournalProgression, creer_session, demarrer_bronze, flux_propre)

est = lambda statut: F.col("status") == statut          # noqa: E731


def compter(statut: str) -> F.Column:
    return F.count(F.when(est(statut), 1))


# ------------------------------------------------------------------ Silver
def demarrer_silver(propre: DataFrame):
    """Flux nettoyé et enrichi -> Parquet partitionné par city et date (sink fichier exactly-once)."""
    return (
        propre
        .withColumn("traite_le", F.current_timestamp())
        .coalesce(1)                                   # un fichier par ville et par micro-batch
        .writeStream.queryName("silver_transactions_clean")
        .format("parquet")
        .partitionBy("city", "date")
        .option("path", SILVER_CLEAN)
        .option("checkpointLocation", f"{CHECKPOINTS}/silver_transactions_clean")
        .outputMode("append")
        .trigger(processingTime="30 seconds")
        .start()
    )


# ------------------------------------------------------------------ fenêtres
def kpi_tumbling(propre: DataFrame) -> DataFrame:
    """Fenêtre tumbling de 10 minutes par ville : nombre de transactions et montant total.

    Une transaction émet plusieurs événements (INITIATED, AUTHORIZED, COMPLETED...) : on la compte
    une seule fois, à son initiation ; le montant total est celui des paiements aboutis (COMPLETED).
    """
    return (
        propre
        .groupBy(F.window("event_time", "10 minutes"), "city")
        .agg(compter("INITIATED").alias("nb_transactions"),
             compter("COMPLETED").alias("nb_completed"),
             compter("REJECTED").alias("nb_rejected"),
             F.round(F.sum(F.when(est("COMPLETED"), F.col("amount_mad")).otherwise(F.lit(0.0))), 2)
              .alias("montant_total_mad"),
             F.count("*").alias("nb_evenements"))
        .select(F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"),
                "city", "nb_transactions", "nb_completed", "nb_rejected", "montant_total_mad",
                "nb_evenements")
    )


def taux_rejet_sliding(propre: DataFrame) -> DataFrame:
    """Fenêtre sliding de 10 minutes glissant toutes les 5 minutes : taux de rejet par ville.

    taux_rejet = REJECTED / (REJECTED + COMPLETED), c'est-à-dire parmi les transactions dénouées
    dans la fenêtre (chaque événement appartient à deux fenêtres qui se chevauchent).
    """
    return (
        propre
        .groupBy(F.window("event_time", "10 minutes", "5 minutes"), "city")
        .agg(compter("REJECTED").alias("nb_rejected"), compter("COMPLETED").alias("nb_completed"))
        .withColumn("nb_denouees", F.col("nb_rejected") + F.col("nb_completed"))
        .withColumn("taux_rejet", F.round(F.col("nb_rejected") / F.col("nb_denouees"), 4))
        .select(F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"),
                "city", "nb_rejected", "nb_completed", "nb_denouees", "taux_rejet")
    )


def sessions_appareil(propre: DataFrame) -> DataFrame:
    """Fenêtre de session par appareil : la session se ferme après 5 minutes d'inactivité."""
    return (
        propre
        .groupBy(F.session_window("event_time", "5 minutes"), "device_id")
        .agg(compter("INITIATED").alias("nb_transactions"),
             F.count("*").alias("nb_evenements"),
             F.min("event_time").alias("premier_evenement"),
             F.max("event_time").alias("dernier_evenement"),
             F.round(F.sum(F.when(est("COMPLETED"), F.col("amount_mad")).otherwise(F.lit(0.0))), 2)
              .alias("montant_total_mad"))
        .select(F.col("session_window.start").alias("session_debut"),
                F.col("session_window.end").alias("session_fin"),
                "device_id", "nb_transactions", "nb_evenements", "premier_evenement", "dernier_evenement",
                (F.unix_timestamp("dernier_evenement") - F.unix_timestamp("premier_evenement"))
                .alias("duree_session_s"),
                "montant_total_mad")
    )


# ------------------------------------------------------------------ Gold (Delta Lake)
TABLES_GOLD = {
    GOLD_KPI: """window_start TIMESTAMP, window_end TIMESTAMP, city STRING, nb_transactions BIGINT,
                 nb_completed BIGINT, nb_rejected BIGINT, montant_total_mad DOUBLE,
                 nb_evenements BIGINT, maj_le TIMESTAMP""",
    GOLD_REJET: """window_start TIMESTAMP, window_end TIMESTAMP, city STRING, nb_rejected BIGINT,
                   nb_completed BIGINT, nb_denouees BIGINT, taux_rejet DOUBLE, maj_le TIMESTAMP""",
}


def upsert_delta(chemin: str, cles: list, vue: str):
    """Écriture d'un micro-batch par MERGE : un « upsert » sur la clé de la fenêtre.

    En mode update, un micro-batch contient les fenêtres qu'il vient de modifier : celles déjà
    présentes dans la table sont mises à jour, les nouvelles sont insérées. Rejouer le même
    micro-batch après une panne redonne la même table : le sink est idempotent.
    """
    condition = " AND ".join(f"t.{c} = s.{c}" for c in cles)

    def ecrire(lot: DataFrame, lot_id: int) -> None:
        lot = lot.withColumn("maj_le", F.current_timestamp()).persist()
        try:
            if lot.isEmpty():
                return
            lot.createOrReplaceTempView(vue)
            lot.sparkSession.sql(f"""
                MERGE INTO delta.`{chemin}` t USING {vue} s ON {condition}
                WHEN MATCHED THEN UPDATE SET *
                WHEN NOT MATCHED THEN INSERT *""")
        finally:
            lot.unpersist()

    return ecrire


def demarrer_gold_merge(resultat: DataFrame, nom: str, chemin: str):
    return (
        resultat.writeStream.queryName(nom)
        .foreachBatch(upsert_delta(chemin, ["city", "window_start"], f"maj_{nom}"))
        .option("checkpointLocation", f"{CHECKPOINTS}/{nom}")
        .outputMode("update")
        .trigger(processingTime="30 seconds")
        .start()
    )


def demarrer_gold_sessions(resultat: DataFrame):
    """Sink Delta natif en mode append : transactionnel (requête, batch) dans le journal Delta."""
    return (
        resultat.writeStream.queryName("gold_device_sessions")
        .format("delta")
        .option("checkpointLocation", f"{CHECKPOINTS}/gold_device_sessions")
        .outputMode("append")
        .trigger(processingTime="60 seconds")
        .start(GOLD_SESSIONS)
    )


def main() -> None:
    p = argparse.ArgumentParser(description="Partie 5 : pipeline de production Spark–Kafka")
    p.add_argument("--max-par-lot", type=int, default=20000,
                   help="maxOffsetsPerTrigger : taille maximale d'un micro-batch (rattrapage)")
    args = p.parse_args()

    spark = creer_session("SahlPay-P5-Pipeline", journal_evenements=False)
    spark.sparkContext.setLogLevel("WARN")
    spark.streams.addListener(JournalProgression(RESULTATS / "partie5_progress.jsonl", groupe_kafka="sahlpay"))
    print(f"Pipeline SahlPay | Spark {spark.version} | {spark.sparkContext.master} | "
          f"application {spark.sparkContext.applicationId}", flush=True)

    for chemin, colonnes in TABLES_GOLD.items():      # tables Delta créées vides au premier lancement
        spark.sql(f"CREATE TABLE IF NOT EXISTS delta.`{chemin}` ({colonnes}) USING DELTA")

    propre = lambda: flux_propre(spark, max_par_lot=args.max_par_lot)      # noqa: E731
    requetes = [
        demarrer_bronze(spark, max_par_lot=args.max_par_lot),
        demarrer_silver(propre()),
        demarrer_gold_merge(kpi_tumbling(propre()), "gold_kpi_city_10min", GOLD_KPI),
        demarrer_gold_merge(taux_rejet_sliding(propre()), "gold_reject_rate_sliding", GOLD_REJET),
        demarrer_gold_sessions(sessions_appareil(propre())),
    ]
    for r in requetes:
        print(f"  requête {r.name:<28} id={r.id} run={r.runId}", flush=True)

    try:
        spark.streams.awaitAnyTermination()            # bloque tant que toutes les requêtes tournent
    finally:
        erreurs = [(r.name, r.exception()) for r in requetes if r.exception() is not None]
        for nom, erreur in erreurs:
            print(f"ÉCHEC de la requête {nom} : {erreur}", file=sys.stderr, flush=True)
        for r in requetes:
            if r.isActive:
                r.stop()
        spark.stop()
    sys.exit(1)        # une requête s'est arrêtée : le conteneur est relancé et reprend au checkpoint


if __name__ == "__main__":
    main()
