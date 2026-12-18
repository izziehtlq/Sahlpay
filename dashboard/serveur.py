#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Tableau de bord conformité SahlPay — serveur HTTP minimal (bibliothèque standard + pyarrow).

Aucun Spark ici : le tableau de bord doit rester disponible pendant que le pipeline occupe les
4 cœurs du cluster. Les tables Delta de la couche Gold sont lues directement dans MinIO : on
rejoue leur journal de transactions (`_delta_log/*.json`, actions `add` / `remove`) pour connaître
les fichiers Parquet actifs, exactement comme le ferait un lecteur Delta.

    docker compose up -d dashboard          ->  http://localhost:8050

Données servies par /api/donnees :
  * gold/kpi_city_10min            fenêtres tumbling de 10 minutes par ville
  * gold/reject_rate_city_sliding  taux de rejet sur fenêtre glissante
  * gold/device_sessions           sessions par appareil
  * gold/graph_analysis            cas inhabituels issus de l'analyse de graphes (Partie 6)
  * results/streaming/partie5_progress.jsonl + offsets Kafka : santé du pipeline
"""
from __future__ import annotations

import json
import os
import re
import threading
import time
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import unquote

import pyarrow.dataset as ds
import pyarrow.fs as pafs
import pyarrow.parquet as pq

ICI = Path(__file__).resolve().parent
PORT = int(os.environ.get("DASHBOARD_PORT", "8050"))
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:29092")
TOPIC = "transactions"
JOURNAL = Path(os.environ.get("SAHLPAY_RESULTS", "/opt/workspace/results")) / "streaming" / "partie5_progress.jsonl"
DUREE_CACHE_S = 5.0
FENETRES_AFFICHEES = 36                 # 6 heures de fenêtres de 10 minutes

s3 = pafs.S3FileSystem(
    endpoint_override=os.environ.get("MINIO_ENDPOINT", "minio:9000"), scheme="http",
    access_key=os.environ.get("MINIO_ACCESS_KEY", "minioadmin"),
    secret_key=os.environ.get("MINIO_SECRET_KEY", "minioadmin"))


def iso(valeur):
    """Horodatage -> chaîne ISO 8601 UTC (les valeurs sans fuseau écrites par Spark sont en UTC)."""
    if isinstance(valeur, datetime):
        if valeur.tzinfo is None:
            valeur = valeur.replace(tzinfo=timezone.utc)
        return valeur.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    return valeur


class TableDelta:
    """Lecteur Delta minimal : rejoue le journal de transactions, puis lit les fichiers actifs."""

    def __init__(self, chemin: str):
        self.chemin = chemin
        self.version = -1
        self.actifs: dict = {}          # chemin relatif du fichier Parquet -> lignes déjà lues (ou None)

    def _rejouer_journal(self) -> None:
        journal = f"{self.chemin}/_delta_log"
        infos = s3.get_file_info(pafs.FileSelector(journal, allow_not_found=True))
        versions = sorted(int(i.base_name[:20]) for i in infos if re.fullmatch(r"\d{20}\.json", i.base_name))
        for version in versions:
            if version <= self.version:
                continue
            with s3.open_input_stream(f"{journal}/{version:020d}.json") as f:
                for ligne in f.read().decode("utf-8").splitlines():
                    action = json.loads(ligne)
                    if "add" in action:
                        self.actifs.setdefault(unquote(action["add"]["path"]), None)
                    elif "remove" in action:
                        self.actifs.pop(unquote(action["remove"]["path"]), None)
            self.version = version

    def lignes(self) -> list:
        self._rejouer_journal()
        resultat = []
        for fichier, contenu in list(self.actifs.items()):
            if contenu is None:
                contenu = pq.read_table(f"{self.chemin}/{fichier}", filesystem=s3).to_pylist()
                self.actifs[fichier] = contenu
            resultat.extend(contenu)
        return resultat


KPI = TableDelta("lake/gold/kpi_city_10min")
REJET = TableDelta("lake/gold/reject_rate_city_sliding")
SESSIONS = TableDelta("lake/gold/device_sessions")


def lire_parquet(chemin: str) -> list:
    """Dossier Parquet simple (éventuellement partitionné façon Hive) ; liste vide s'il n'existe pas."""
    if s3.get_file_info(chemin).type == pafs.FileType.NotFound:
        return []
    jeu = ds.dataset(chemin, filesystem=s3, format="parquet", partitioning="hive",
                     ignore_prefixes=["_", "."])
    return jeu.to_table().to_pylist()


# ------------------------------------------------------------------ santé du pipeline
_kafka = None


def offsets_fin_kafka() -> dict | None:
    """Offsets de fin du topic (ce que le générateur a publié)."""
    global _kafka
    try:
        from kafka import KafkaConsumer, TopicPartition
        if _kafka is None:
            _kafka = KafkaConsumer(bootstrap_servers=KAFKA_BOOTSTRAP.split(","))
        partitions = [TopicPartition(TOPIC, p) for p in sorted(_kafka.partitions_for_topic(TOPIC) or [])]
        fin = _kafka.end_offsets(partitions) if partitions else {}
        return {str(tp.partition): int(o) for tp, o in fin.items()} or None
    except Exception:                                   # Kafka arrêté : le tableau de bord reste servi
        _kafka = None
        return None


def etat_pipeline() -> dict:
    """Dernier micro-batch et historique récent de chaque requête, d'après le journal de progression."""
    requetes: dict = {}
    if JOURNAL.exists():
        with JOURNAL.open("rb") as f:
            f.seek(0, os.SEEK_END)
            f.seek(max(0, f.tell() - 1_500_000))
            lignes = f.read().decode("utf-8", errors="ignore").splitlines()[1:]
        for brute in lignes:
            try:
                lot = json.loads(brute)
            except ValueError:
                continue
            if "batchId" not in lot or not lot.get("numInputRows"):
                continue
            source = lot["sources"][0]
            etat = lot.get("stateOperators") or []
            requete = requetes.setdefault(lot["name"], {"name": lot["name"], "historique": []})
            requete.update({
                "batch": lot["batchId"], "horodatage": lot["timestamp"], "lignes": lot["numInputRows"],
                "duree_ms": lot["durationMs"].get("triggerExecution"),
                "debit_traitement": round(lot.get("processedRowsPerSecond") or 0.0, 1),
                "watermark": (lot.get("eventTime") or {}).get("watermark"),
                "offsets": (source.get("endOffset") or {}).get(TOPIC),
                "lignes_etat": sum(o.get("numRowsTotal", 0) for o in etat)})
            requete["hors_watermark"] = requete.get("hors_watermark", 0) + sum(
                o.get("numRowsDroppedByWatermark", 0) for o in etat)
            requete["historique"].append({"t": lot["timestamp"], "lignes": lot["numInputRows"],
                                          "duree_ms": lot["durationMs"].get("triggerExecution")})
    fin = offsets_fin_kafka()
    maintenant = datetime.now(timezone.utc)
    for requete in requetes.values():
        requete["historique"] = requete["historique"][-60:]
        if fin and requete.get("offsets"):
            requete["retard_messages"] = sum(max(0, fin[p] - int(o)) for p, o in requete["offsets"].items() if p in fin)
        try:
            vu = datetime.strptime(requete["horodatage"][:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
            requete["age_s"] = round((maintenant - vu).total_seconds())
        except (KeyError, ValueError):
            requete["age_s"] = None
    return {"requetes": sorted(requetes.values(), key=lambda r: r["name"]), "kafka_fin": fin,
            "messages_publies": sum(fin.values()) if fin else None}


# ------------------------------------------------------------------ instantané complet
def instantane() -> dict:
    kpi = sorted(KPI.lignes(), key=lambda l: (l["window_start"], l["city"]))
    fenetres = sorted({l["window_start"] for l in kpi})[-FENETRES_AFFICHEES:]
    debut = fenetres[0] if fenetres else None
    kpi = [l for l in kpi if debut is not None and l["window_start"] >= debut]

    rejet = sorted(REJET.lignes(), key=lambda l: (l["window_start"], l["city"]))
    if rejet:
        limite = max(l["window_start"] for l in rejet) - timedelta(hours=6)
        rejet = [l for l in rejet if l["window_start"] >= limite]

    sessions = SESSIONS.lignes()
    longues = sorted(sessions, key=lambda l: (-l["nb_transactions"], -l["duree_session_s"]))[:8]
    resume_sessions = {
        "total": len(sessions),
        "duree_moyenne_s": round(sum(l["duree_session_s"] for l in sessions) / len(sessions), 1) if sessions else None,
        "transactions_moyennes": round(sum(l["nb_transactions"] for l in sessions) / len(sessions), 2) if sessions else None,
        "principales": longues}

    anomalies = [{k: v for k, v in l.items() if k != "scenario_injecte"}     # la vérité terrain reste hors écran
                 for l in lire_parquet("lake/gold/graph_analysis")]
    anomalies.sort(key=lambda l: (l["anomaly_type"], -(l["valeur"] or 0)))
    comptes_centraux = sorted(lire_parquet("lake/gold/graphx_wallet_metrics"),
                              key=lambda l: -(l.get("pagerank") or 0))[:8]

    donnees = {"genere_le": datetime.now(timezone.utc), "kpi": kpi, "rejet": rejet, "sessions": resume_sessions,
               "anomalies": anomalies, "comptes_centraux": comptes_centraux, "pipeline": etat_pipeline(),
               "versions_delta": {"kpi_city_10min": KPI.version, "reject_rate_city_sliding": REJET.version,
                                  "device_sessions": SESSIONS.version}}
    return json.loads(json.dumps(donnees, default=iso))


_verrou = threading.Lock()
_cache = {"instant": 0.0, "corps": b"{}"}


def corps_donnees() -> bytes:
    with _verrou:
        if time.time() - _cache["instant"] > DUREE_CACHE_S:
            try:
                _cache["corps"] = json.dumps(instantane(), ensure_ascii=False).encode("utf-8")
            except Exception as exc:                    # MinIO indisponible, table en cours de création...
                _cache["corps"] = json.dumps({"erreur": repr(exc)}, ensure_ascii=False).encode("utf-8")
            _cache["instant"] = time.time()
        return _cache["corps"]


class Requete(BaseHTTPRequestHandler):
    def _repondre(self, code: int, type_mime: str, corps: bytes) -> None:
        self.send_response(code)
        self.send_header("Content-Type", type_mime)
        self.send_header("Content-Length", str(len(corps)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(corps)

    def do_GET(self) -> None:                           # noqa: N802 (nom imposé par http.server)
        chemin = self.path.split("?")[0]
        if chemin == "/api/donnees":
            self._repondre(200, "application/json; charset=utf-8", corps_donnees())
        elif chemin in ("/", "/index.html"):
            self._repondre(200, "text/html; charset=utf-8", (ICI / "index.html").read_bytes())
        else:
            self._repondre(404, "text/plain; charset=utf-8", b"introuvable")

    def log_message(self, *args) -> None:               # pas de journal par requête
        pass


if __name__ == "__main__":
    print(f"Tableau de bord conformité SahlPay : http://localhost:{PORT}", flush=True)
    ThreadingHTTPServer(("0.0.0.0", PORT), Requete).serve_forever()
