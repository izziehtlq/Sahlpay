#!/usr/bin/env bash
# Partie 5, question 6 — Offsets et reprise après arrêt.
#
# On arrête le pipeline, on laisse le générateur publier pendant au moins 2 minutes, puis on
# relance : le traitement doit reprendre à l'offset exact où il s'était arrêté (checkpoint),
# sans perte ni doublon. Tout le déroulé est conservé dans results/partie5_reprise.log.
#
#   bash scripts/demo_reprise.sh            (pipeline et générateur déjà démarrés)
set -uo pipefail
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/.."

PAUSE=${PAUSE:-120}                 # durée minimale de l'arrêt, en secondes
RATTRAPAGE=${RATTRAPAGE:-150}       # temps laissé au pipeline pour rattraper son retard
GROUPE=sahlpay-silver_transactions_clean
KAFKA="docker compose exec -T kafka /opt/kafka/bin"
JOURNAL=results/partie5_reprise.log

etape()   { echo; echo "===== [$(date -u +%H:%M:%S) UTC] $* ====="; }
offsets() { $KAFKA/kafka-get-offsets.sh --bootstrap-server kafka:29092 --topic transactions; }
groupe()  { $KAFKA/kafka-consumer-groups.sh --bootstrap-server kafka:29092 --describe --group "$GROUPE" 2>&1 | sed '/^$/d'; }
reprises() {
  docker compose exec -T jupyter python3 - <<'EOF'
import json
lignes = [json.loads(l) for l in open("/opt/workspace/results/streaming/partie5_progress.jsonl", encoding="utf-8")]
dernier_demarrage = max(i for i, l in enumerate(lignes) if l.get("evenement") == "demarrage"
                        and l.get("name") == "bronze_transactions_raw")
vus = set()
for l in lignes[dernier_demarrage:]:
    nom = l.get("name")
    if "batchId" in l and nom not in vus and l.get("numInputRows", 0) > 0:
        vus.add(nom)
        s = l["sources"][0]
        print(f"{nom:<28} batch {l['batchId']:>4} | {l['numInputRows']:>6} lignes lues | "
              f"de {json.dumps(s['startOffset']['transactions'], sort_keys=True)} "
              f"à {json.dumps(s['endOffset']['transactions'], sort_keys=True)}")
EOF
}

{
  etape "1. Pipeline en marche : offsets de fin du topic et consumer group de supervision"
  offsets; groupe

  etape "2. Arrêt du pipeline (docker compose stop pipeline) — le générateur continue de publier"
  docker compose --profile stream stop pipeline 2>&1 | tail -1
  debut=$(date +%s)

  etape "3. Contrôle à l'arrêt : checkpoints, Bronze, Silver, Gold"
  docker compose exec -T jupyter spark-submit streaming/controle_reprise.py --etiquette avant_arret \
    2>results/streaming/controle_stderr.log | sed -n '/^--- Bilan/,$p'

  reste=$(( PAUSE - ($(date +%s) - debut) ))
  [ "$reste" -gt 0 ] && sleep "$reste"
  etape "4. Après $(( $(date +%s) - debut )) s d'arrêt : le topic a avancé, le retard (LAG) s'est creusé"
  offsets; groupe

  etape "5. Redémarrage du pipeline (docker compose start pipeline)"
  docker compose --profile stream start pipeline 2>&1 | tail -1
  sleep "$RATTRAPAGE"

  etape "6. Premier micro-batch de chaque requête après la reprise (journal de progression)"
  reprises

  etape "7. Retard résorbé : le consumer group a rejoint la fin du topic"
  offsets; groupe
} 2>&1 | tee "$JOURNAL"
