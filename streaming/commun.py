# -*- coding: utf-8 -*-
"""
Briques communes aux traitements Structured Streaming de SahlPay (Parties 4 et 5).

    Kafka (topic transactions) --> Bronze (JSON brut) --> Silver (Parquet nettoyé, enrichi) --> Gold (Delta)

Tout ce qui est partagé par `partie4_streaming.py` et `partie5_pipeline.py` est ici : chemins du
data lake, schémas explicites (ceux de la Partie 3), lecture du topic, décodage JSON, nettoyage,
enrichissement et journal des micro-batches.
"""
from __future__ import annotations

import json
import os
import socket
import threading
import time
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.streaming import StreamingQueryListener
from pyspark.sql.types import DoubleType, StringType, StructField, StructType, TimestampType

# ------------------------------------------------------------------ emplacements
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:29092")
TOPIC = "transactions"

LAKE = "s3a://lake"
MERCHANTS = f"{LAKE}/bronze/merchants/merchants.json"
BRONZE_RAW = f"{LAKE}/bronze/transactions_raw"
SILVER_CLEAN = f"{LAKE}/silver/transactions_clean"
GOLD_KPI = f"{LAKE}/gold/kpi_city_10min"
GOLD_REJET = f"{LAKE}/gold/reject_rate_city_sliding"
GOLD_SESSIONS = f"{LAKE}/gold/device_sessions"
CHECKPOINTS = f"{LAKE}/checkpoints"

RESULTATS = Path(os.environ.get("SAHLPAY_RESULTS", "/opt/workspace/results")) / "streaming"

WATERMARK = "10 minutes"          # retard toléré sur event_time (sujet, Partie 4 question 6)
STATUTS = ["INITIATED", "AUTHORIZED", "COMPLETED", "REJECTED", "REVERSED"]

# ------------------------------------------------------------------ schémas explicites (Partie 3)
SCHEMA_TX = StructType([
    StructField("tx_id", StringType()),
    StructField("type", StringType()),             # P2M | P2P
    StructField("payer_wallet", StringType()),
    StructField("payee_id", StringType()),         # M-xxx (commerçant) ou W-xxxxx (particulier)
    StructField("device_id", StringType()),
    StructField("city", StringType()),
    StructField("channel", StringType()),          # APP | QR | USSD
    StructField("status", StringType()),
    StructField("amount_mad", DoubleType()),
    StructField("event_time", TimestampType()),
])
SCHEMA_MERCHANTS = StructType([
    StructField("merchant_id", StringType()),
    StructField("name", StringType()),
    StructField("city", StringType()),
    StructField("category", StringType()),
    StructField("latitude", DoubleType()),
    StructField("longitude", DoubleType()),
])
COLONNES_TX = [f.name for f in SCHEMA_TX.fields]


# ------------------------------------------------------------------ session
def creer_session(nom: str, partitions_shuffle: int = 4, journal_evenements: bool = True) -> SparkSession:
    """SparkSession sur le cluster standalone, réglée pour des requêtes continues.

    * `spark.sql.shuffle.partitions` = 4 : chaque opérateur à état (dédoublonnage, fenêtres) écrit
      un fichier d'état par partition et par micro-batch ; 200 (défaut) noierait MinIO de petits
      fichiers. La valeur est figée dans le checkpoint au premier démarrage.
    * rétention réduite de l'interface : un flux produit des milliers de jobs par heure.
    """
    return (
        SparkSession.builder
        .appName(nom)
        .master(os.environ.get("SPARK_MASTER", "spark://spark-master:7077"))
        .config("spark.driver.host", os.environ.get("SPARK_DRIVER_HOST", socket.gethostname()))
        .config("spark.driver.bindAddress", "0.0.0.0")
        .config("spark.sql.shuffle.partitions", str(partitions_shuffle))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.eventLog.enabled", str(journal_evenements).lower())
        .config("spark.ui.retainedJobs", "300")
        .config("spark.ui.retainedStages", "300")
        .config("spark.sql.ui.retainedExecutions", "60")
        .config("spark.sql.streaming.ui.retainedProgressUpdates", "200")
        .getOrCreate()
    )


# ------------------------------------------------------------------ source Kafka
def lire_kafka(spark: SparkSession, depart: str = "earliest", max_par_lot: int | None = None) -> DataFrame:
    """Table infinie alimentée par le topic `transactions`.

    `startingOffsets` ne sert qu'au tout premier démarrage : ensuite ce sont les offsets du
    checkpoint qui font foi. `maxOffsetsPerTrigger` borne la taille d'un micro-batch (rattrapage
    après un arrêt sans saturer les executors).
    """
    lecteur = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", TOPIC)
        .option("startingOffsets", depart)
        .option("failOnDataLoss", "true")
    )
    if max_par_lot:
        lecteur = lecteur.option("maxOffsetsPerTrigger", str(max_par_lot))
    return lecteur.load()


def brut(kafka_df: DataFrame) -> DataFrame:
    """Message tel que lu dans Kafka : valeur JSON intacte + coordonnées (partition, offset)."""
    return kafka_df.select(
        F.col("key").cast("string").alias("kafka_key"),
        F.col("value").cast("string").alias("value"),
        "topic", "partition", "offset",
        F.col("timestamp").alias("kafka_timestamp"),
    )


def decoder(kafka_df: DataFrame) -> DataFrame:
    """`value` (octets) -> colonnes typées avec `from_json` et le schéma explicite de la Partie 3."""
    return (
        brut(kafka_df)
        .withColumn("tx", F.from_json("value", SCHEMA_TX))
        .select("tx.*",
                F.col("partition").alias("kafka_partition"),
                F.col("offset").alias("kafka_offset"),
                "kafka_timestamp")
    )


# ------------------------------------------------------------------ transformations métier
def est_valide() -> F.Column:
    """Contrôles de la Partie 3 : champs obligatoires, montant positif, statut et type connus."""
    return (F.col("tx_id").isNotNull() & F.col("event_time").isNotNull()
            & F.col("amount_mad").isNotNull() & (F.col("amount_mad") > 0)
            & F.col("status").isin(STATUTS) & F.col("type").isin("P2M", "P2P"))


def amount_band(col: str = "amount_mad") -> F.Column:
    """Tranche de montant sans UDF (`when/otherwise`, version retenue en Partie 3)."""
    return (F.when(F.col(col) < 50, "micro")
             .when(F.col(col) <= 2000, "standard")
             .otherwise("eleve"))


def nettoyer(evenements: DataFrame) -> DataFrame:
    """Nettoyage + dédoublonnage borné par le watermark.

    `dropDuplicatesWithinWatermark(["tx_id", "status"])` (Spark 3.5) est `dropDuplicates` combiné
    au watermark : la clé d'un événement n'est gardée en mémoire que 10 minutes. Avec
    `dropDuplicates(["tx_id", "status"])` seul, `event_time` ne faisant pas partie de la clé,
    l'état ne serait jamais purgé et grossirait indéfiniment.
    """
    return (
        evenements
        .filter(est_valide())
        .withWatermark("event_time", WATERMARK)
        .dropDuplicatesWithinWatermark(["tx_id", "status"])
    )


def referentiel_merchants(spark: SparkSession) -> DataFrame:
    """Référentiel statique des commerçants (300 lignes), lu une fois avec un schéma explicite."""
    return (
        spark.read.schema(SCHEMA_MERCHANTS).json(MERCHANTS)
        .select("merchant_id",
                F.col("name").alias("merchant_name"),
                F.col("category").alias("merchant_category"),
                F.col("city").alias("merchant_city"))
    )


def enrichir(propre: DataFrame, merchants: DataFrame) -> DataFrame:
    """Jointure flux-statique (gauche : les transferts P2P n'ont pas de commerçant) + tranche."""
    return (
        propre
        .join(F.broadcast(merchants), propre.payee_id == merchants.merchant_id, "left")
        .drop("merchant_id")
        .withColumn("amount_band", amount_band())
        .withColumn("date", F.to_date("event_time"))
    )


def flux_propre(spark: SparkSession, max_par_lot: int | None = None) -> DataFrame:
    """Kafka -> décodage -> nettoyage -> dédoublonnage -> enrichissement (base du Silver et du Gold)."""
    return enrichir(nettoyer(decoder(lire_kafka(spark, max_par_lot=max_par_lot))),
                    referentiel_merchants(spark))


# ------------------------------------------------------------------ couche Bronze
def demarrer_bronze(spark: SparkSession, declencheur: str = "30 seconds", max_par_lot: int | None = None):
    """Flux brut -> JSON dans lake/bronze/transactions_raw/ avec son checkpoint dédié."""
    return (
        brut(lire_kafka(spark, max_par_lot=max_par_lot))
        .withColumn("ingest_date", F.to_date("kafka_timestamp"))
        .coalesce(1)                                   # un fichier par micro-batch et par jour
        .writeStream.queryName("bronze_transactions_raw")
        .format("json")
        .partitionBy("ingest_date")
        .option("path", BRONZE_RAW)
        .option("checkpointLocation", f"{CHECKPOINTS}/bronze_transactions_raw")
        .outputMode("append")
        .trigger(processingTime=declencheur)
        .start()
    )


# ------------------------------------------------------------------ journal des micro-batches
class JournalProgression(StreamingQueryListener):
    """Écrit la progression de chaque micro-batch (une ligne JSON) dans results/streaming/.

    Option `groupe_kafka` : publie aussi les offsets validés de chaque requête dans un consumer
    group Kafka `<groupe_kafka>-<requête>`. Spark ne s'en sert pas pour reprendre (seul le
    checkpoint fait foi) ; cela rend le retard du pipeline visible avec l'outil standard
    `kafka-consumer-groups.sh --describe`.
    """

    def __init__(self, fichier: Path, groupe_kafka: str | None = None):
        super().__init__()
        self.fichier = Path(fichier)
        self.fichier.parent.mkdir(parents=True, exist_ok=True)
        self.groupe_kafka = groupe_kafka
        self._verrou = threading.Lock()
        self._consommateurs: dict = {}

    def _ecrire(self, ligne: dict) -> None:
        with self._verrou, self.fichier.open("a", encoding="utf-8") as f:
            f.write(json.dumps(ligne, ensure_ascii=False) + "\n")

    def onQueryStarted(self, event) -> None:
        self._ecrire({"evenement": "demarrage", "name": event.name, "id": str(event.id),
                      "runId": str(event.runId), "timestamp": event.timestamp})

    def onQueryProgress(self, event) -> None:
        progression = json.loads(event.progress.json)
        self._ecrire(progression)
        if self.groupe_kafka and progression.get("numInputRows", 0) > 0:
            try:
                self._publier_offsets(progression)
            except Exception as exc:                    # la supervision ne doit jamais arrêter le flux
                self._ecrire({"evenement": "avertissement", "name": progression.get("name"),
                              "message": f"offsets non publiés dans Kafka : {exc!r}"})

    def onQueryIdle(self, event) -> None:
        pass

    def onQueryTerminated(self, event) -> None:
        self._ecrire({"evenement": "arret", "id": str(event.id), "runId": str(event.runId),
                      "exception": event.exception, "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())})

    def _publier_offsets(self, progression: dict) -> None:
        from kafka import KafkaConsumer, TopicPartition
        from kafka.structs import OffsetAndMetadata

        nom = progression.get("name") or progression["id"]
        positions = {}
        for source in progression.get("sources", []):
            fin = source.get("endOffset") or {}
            if isinstance(fin, str):
                fin = json.loads(fin)
            for topic, partitions in fin.items():
                for partition, offset in partitions.items():
                    champs = [int(offset), ""] + ([-1] if len(OffsetAndMetadata._fields) > 2 else [])
                    positions[TopicPartition(topic, int(partition))] = OffsetAndMetadata(*champs)
        if not positions:
            return
        with self._verrou:
            consommateur = self._consommateurs.get(nom)
            if consommateur is None:
                consommateur = KafkaConsumer(bootstrap_servers=KAFKA_BOOTSTRAP.split(","),
                                             group_id=f"{self.groupe_kafka}-{nom}",
                                             enable_auto_commit=False)
                consommateur.assign(list(positions))
                self._consommateurs[nom] = consommateur
            consommateur.commit(positions)


def resume_requete(requete) -> dict:
    """Synthèse d'une requête à partir de ses derniers micro-batches (affichage de fin d'exécution)."""
    lots = requete.recentProgress
    if not lots:
        return {"requete": requete.name, "micro_batches": 0}
    dernier = lots[-1]
    return {
        "requete": requete.name,
        "dernier_batch": dernier["batchId"],
        "lignes_lues_dernier_batch": dernier["numInputRows"],
        "debit_traitement_lignes_s": round(dernier.get("processedRowsPerSecond") or 0.0, 1),
        "watermark": dernier.get("eventTime", {}).get("watermark"),
        "offsets_fin": (dernier["sources"][0].get("endOffset") if dernier.get("sources") else None),
    }
