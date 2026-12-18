#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
producer.py — Générateur d'événements de transactions SahlPay.ma (portefeuille mobile fictif).

Chaque transaction produit un événement JSON par changement d'état :
    INITIATED -> AUTHORIZED -> COMPLETED        (cas nominal)
    INITIATED -> REJECTED                       (refus immédiat)
    INITIATED -> AUTHORIZED -> REJECTED         (refus après autorisation)
    INITIATED -> AUTHORIZED -> COMPLETED -> REVERSED   (remboursement / annulation)

Modes :
  --mode file  : écrit N événements (un JSON par ligne) dans un fichier .jsonl (historique batch).
  --mode kafka : publie les événements en continu dans le topic Kafka `transactions`
                 (clé = tx_id : tous les événements d'une transaction vont dans la même partition).

Cas réels simulés volontairement :
  * ~5 % d'événements en retard : event_time antérieur de 1 à 15 minutes à l'arrivée
    (téléphone hors réseau) ;
  * ~2 % de doublons : même tx_id et même status, renvoyés une seconde fois ;
  * scénarios de fraude injectés :
      - appareils partagés par de nombreux comptes,
      - transferts circulaires A -> B -> C -> A,
      - comptes collecteurs qui reçoivent de nombreux petits virements.
    Les scénarios injectés sont décrits dans un fichier « vérité terrain » JSON (utile en Partie 6).

Exemples :
  python producer.py --mode file --n 50000
  python producer.py --mode kafka --rate 20 --bootstrap localhost:9092
"""
from __future__ import annotations

import argparse
import heapq
import itertools
import json
import os
import random
import sys
import time
from collections import Counter
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent
DATA = ROOT / "data"

CITIES = ["Casablanca", "Rabat", "Marrakech", "Fes", "Tanger",
          "Agadir", "Meknes", "Oujda", "Kenitra", "Tetouan"]
CITY_WEIGHTS = [0.28, 0.13, 0.12, 0.10, 0.10, 0.08, 0.06, 0.05, 0.04, 0.04]
# Facteur de rejet par ville (qualité réseau, profil de risque) -> taux de rejet non uniforme
CITY_REJECT_FACTOR = {"Casablanca": 1.0, "Rabat": 0.9, "Marrakech": 1.1, "Fes": 1.0,
                      "Tanger": 1.05, "Agadir": 1.0, "Meknes": 1.1, "Oujda": 1.4,
                      "Kenitra": 1.15, "Tetouan": 1.2}

# Montants (MAD) par catégorie de commerçant : loi log-normale (mu, sigma) bornée [min, max]
CATEGORY_AMOUNTS = {
    "epicerie": (4.2, 0.7, 5.0, 1500.0),
    "restauration": (4.6, 0.6, 15.0, 2500.0),
    "carburant": (5.6, 0.45, 50.0, 1500.0),
    "pharmacie": (4.8, 0.8, 10.0, 4000.0),
    "e-commerce": (6.0, 0.9, 30.0, 15000.0),
    "transport": (3.6, 0.7, 7.0, 800.0),
    "habillement": (6.0, 0.6, 50.0, 6000.0),
}
TELECOM_AMOUNTS = [5, 10, 20, 25, 50, 100, 200]       # recharges : montants fixes
TELECOM_WEIGHTS = [0.08, 0.25, 0.25, 0.07, 0.20, 0.10, 0.05]
P2P_AMOUNT = (5.4, 1.0, 10.0, 20000.0)

LATE_RATE = 0.05            # ~5 % d'événements en retard
LATE_MIN_S, LATE_MAX_S = 60.0, 15 * 60.0
DUP_RATE = 0.02             # ~2 % de doublons
EVENTS_PER_TX = 2.97        # nombre moyen d'événements par transaction (flux ci-dessus)

# Activité horaire (heure locale Maroc = UTC+1) : creux la nuit, pics à midi et le soir
HOUR_WEIGHTS = [0.15, 0.10, 0.07, 0.05, 0.05, 0.10, 0.30, 0.60, 0.90, 1.00, 1.10, 1.30,
                1.50, 1.40, 1.10, 1.00, 1.00, 1.10, 1.30, 1.45, 1.40, 1.10, 0.70, 0.35]

OK_FLOW = ["INITIATED", "AUTHORIZED", "COMPLETED"]


def iso(ts: float) -> str:
    return datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_iso(value: str) -> float:
    return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()


@dataclass
class Tx:
    t0: float
    type: str
    payer: str
    payee: str
    device: str
    city: str
    channel: str
    amount: float
    flow: list
    scenario: str | None = None
    tx_id: str = ""

    def event(self, status: str, event_time: float) -> dict:
        return {
            "tx_id": self.tx_id,
            "type": self.type,
            "payer_wallet": self.payer,
            "payee_id": self.payee,
            "device_id": self.device,
            "city": self.city,
            "channel": self.channel,
            "status": status,
            "amount_mad": self.amount,
            "event_time": iso(event_time),
        }


class World:
    """Population simulée : portefeuilles, appareils, contacts habituels et commerçants."""

    def __init__(self, rng: random.Random, merchants: list, n_wallets: int):
        self.rng = rng
        self.merchants = merchants
        self.merchants_by_city = {c: [m for m in merchants if m["city"] == c] for c in CITIES}
        self.wallets = [f"W-{10000 + i}" for i in range(n_wallets)]
        self.used_devices: set = set()
        self.reserved: set = set()          # comptes utilisés par les scénarios injectés
        self.home = {w: rng.choices(CITIES, CITY_WEIGHTS)[0] for w in self.wallets}
        self.devices = {w: [self.new_device() for _ in range(1 if rng.random() < 0.8 else 2)]
                        for w in self.wallets}
        self.contacts = {}
        for w in self.wallets:              # quelques contacts habituels (famille, amis)
            contacts = set()
            while len(contacts) < 4:
                c = rng.choice(self.wallets)
                if c != w:
                    contacts.add(c)
            self.contacts[w] = sorted(contacts)

    def new_device(self) -> str:
        while True:
            dev = "D-" + "".join(self.rng.choice("0123456789abcdef") for _ in range(6))
            if dev not in self.used_devices:
                self.used_devices.add(dev)
                return dev

    def pick_wallets(self, k: int, exclude=()) -> list:
        excluded = set(exclude) | self.reserved
        chosen: list = []
        while len(chosen) < k:
            w = self.rng.choice(self.wallets)
            if w not in excluded and w not in chosen:
                chosen.append(w)
        return chosen

    def lognormal(self, mu: float, sigma: float, lo: float, hi: float) -> float:
        return round(min(max(self.rng.lognormvariate(mu, sigma), lo), hi), 2)

    def merchant_amount(self, category: str) -> float:
        if category == "telecom":
            return float(self.rng.choices(TELECOM_AMOUNTS, TELECOM_WEIGHTS)[0])
        return self.lognormal(*CATEGORY_AMOUNTS[category])

    def pick_flow(self, channel: str, amount: float, tx_type: str, city: str) -> list:
        reject = 0.07 * CITY_REJECT_FACTOR[city]
        if channel == "USSD":
            reject *= 1.6
        if amount > 2000:
            reject *= 1.6
        if tx_type == "P2P":
            reject *= 1.15
        reject = min(reject, 0.5)
        u = self.rng.random()
        if u < reject * 0.6:
            return ["INITIATED", "REJECTED"]
        if u < reject:
            return ["INITIATED", "AUTHORIZED", "REJECTED"]
        if u < reject + 0.02:
            return ["INITIATED", "AUTHORIZED", "COMPLETED", "REVERSED"]
        return list(OK_FLOW)

    def normal_tx(self, t0: float, payer: str | None = None, device: str | None = None,
                  scenario: str | None = None) -> Tx:
        rng = self.rng
        payer = payer or rng.choice(self.wallets)
        device = device or rng.choice(self.devices[payer])
        if rng.random() < 0.70:                                   # P2M : paiement commerçant
            local = self.merchants_by_city.get(self.home[payer]) or self.merchants
            m = rng.choice(local) if rng.random() < 0.75 else rng.choice(self.merchants)
            if m["category"] == "e-commerce":
                channel = "APP"
            else:
                channel = rng.choices(["QR", "APP", "USSD"], [0.62, 0.28, 0.10])[0]
            tx = Tx(t0, "P2M", payer, m["merchant_id"], device, m["city"], channel,
                    self.merchant_amount(m["category"]), [], scenario)
        else:                                                     # P2P : transfert entre particuliers
            payee = rng.choice(self.contacts[payer]) if rng.random() < 0.6 else rng.choice(self.wallets)
            if payee == payer:
                payee = self.contacts[payer][0]
            channel = rng.choices(["APP", "USSD"], [0.78, 0.22])[0]
            tx = Tx(t0, "P2P", payer, payee, device, self.home[payer], channel,
                    self.lognormal(*P2P_AMOUNT), [], scenario)
        tx.flow = self.pick_flow(tx.channel, tx.amount, tx.type, tx.city)
        return tx

    def p2p(self, t0: float, payer: str, payee: str, amount: float, channel: str = "APP",
            scenario: str | None = None) -> Tx:
        return Tx(t0, "P2P", payer, payee, self.devices[payer][0], self.home[payer], channel,
                  round(amount, 2), list(OK_FLOW), scenario)

    def expand(self, tx: Tx, reversal_delay=(600.0, 172800.0)) -> list:
        """Horodatage des changements d'état d'une transaction."""
        out, t, prev = [], tx.t0, None
        for status in tx.flow:
            if prev == "INITIATED":
                t += self.rng.uniform(0.3, 3.0)
            elif prev == "AUTHORIZED":
                t += self.rng.uniform(0.5, 6.0)
            elif prev == "COMPLETED":
                t += self.rng.uniform(*reversal_delay)
            out.append((t, status))
            prev = status
        return out


def sample_time(rng: random.Random, t_start: float, t_end: float) -> float:
    """Instant aléatoire dans [t_start, t_end] suivant le profil d'activité horaire."""
    wmax = max(HOUR_WEIGHTS)
    while True:
        t = rng.uniform(t_start, t_end)
        hour_local = (int(t // 3600) + 1) % 24
        if rng.random() < HOUR_WEIGHTS[hour_local] / wmax:
            return t


def plan_scenarios(world: World, t_start: float, t_end: float, scale: float):
    """Prépare les transactions frauduleuses injectées (mode file) + la vérité terrain."""
    rng = world.rng
    day = 86400.0
    txs: list = []
    truth: dict = {"shared_devices": [], "circular_rings": [], "collectors": []}

    # 1) Appareils partagés par de nombreux comptes
    for _ in range(max(1, round(2 * scale))):
        dev = world.new_device()
        accounts = world.pick_wallets(rng.randint(12, 18))
        world.reserved.update(accounts)
        w0 = rng.uniform(t_start, t_end - 4 * day)
        n = 0
        for w in accounts:
            for _ in range(rng.randint(2, 3)):
                txs.append(world.normal_tx(w0 + rng.uniform(0, 3 * day), payer=w, device=dev,
                                           scenario="shared_device"))
                n += 1
        truth["shared_devices"].append({"device_id": dev, "n_wallets": len(accounts),
                                        "wallets": sorted(accounts), "n_transactions": n})

    # 2) Transferts circulaires A -> B -> C -> A (répétés sur plusieurs jours)
    for _ in range(max(1, round(3 * scale))):
        ring = world.pick_wallets(3)
        world.reserved.update(ring)
        base = round(rng.uniform(1500, 4800), -1)
        cycles = rng.randint(2, 3)
        t = rng.uniform(t_start, t_end - 4 * day)
        for _ in range(cycles):
            amount = base
            for src, dst in zip(ring, ring[1:] + ring[:1]):
                t += rng.uniform(300, 2400)                      # 5 à 40 min entre deux sauts
                amount = round(amount * rng.uniform(0.97, 0.995), 2)
                txs.append(world.p2p(t, src, dst, amount, scenario="circular_ring"))
            t += rng.uniform(6 * 3600, 30 * 3600)
        truth["circular_rings"].append({"wallets": ring, "cycle": " -> ".join(ring + ring[:1]),
                                        "n_cycles": cycles, "base_amount_mad": base})

    # 3) Comptes collecteurs : nombreux petits virements entrants d'expéditeurs distincts
    for _ in range(max(1, round(3 * scale))):
        (collector,) = world.pick_wallets(1)
        world.reserved.add(collector)
        senders = world.pick_wallets(rng.randint(35, 60), exclude=[collector])
        t_c = rng.uniform(t_start, t_end - 6 * day)
        for s in senders:
            txs.append(world.p2p(t_c + rng.uniform(0, 5 * day), s, collector, rng.uniform(20, 150),
                                 channel=rng.choice(["APP", "APP", "USSD"]), scenario="collector"))
        truth["collectors"].append({"wallet": collector, "n_incoming_transfers": len(senders),
                                    "n_distinct_senders": len(senders), "amount_range_mad": [20, 150]})
    return txs, truth


def run_file(args, world: World) -> None:
    rng = world.rng
    n_target = args.n
    t_start = parse_iso(args.start)
    t_end = t_start + args.days * 86400.0
    scen_txs, truth = plan_scenarios(world, t_start, t_start + 0.9 * (t_end - t_start), n_target / 50000.0)

    scen_events = sum(len(t.flow) for t in scen_txs) * (1 + DUP_RATE)
    n_normal = max(0, int(0.97 * (n_target - scen_events) / (EVENTS_PER_TX * (1 + DUP_RATE))))
    txs = [world.normal_tx(sample_time(rng, t_start, t_end)) for _ in range(n_normal)] + scen_txs

    events: list = []   # [arrivée, event_time, tx, status, doublon?, retard?]

    def add_events(tx: Tx) -> None:
        for event_time, status in world.expand(tx):
            late = rng.random() < LATE_RATE
            arrival = event_time + (rng.uniform(LATE_MIN_S, LATE_MAX_S) if late else 0.0)
            events.append([arrival, event_time, tx, status, False, late])
            if rng.random() < DUP_RATE:
                events.append([arrival + rng.uniform(1.0, 90.0), event_time, tx, status, True, late])

    for tx in txs:
        add_events(tx)
    while len(events) < n_target:                       # complément pour atteindre exactement N
        tx = world.normal_tx(sample_time(rng, t_start, t_end))
        txs.append(tx)
        add_events(tx)
    excess = len(events) - n_target
    if excess > 0:                                      # on retire quelques doublons en trop
        dup_idx = [i for i, e in enumerate(events) if e[4]]
        drop = set(rng.sample(dup_idx, min(excess, len(dup_idx))))
        events = [e for i, e in enumerate(events) if i not in drop]

    # Identifiants chronologiques : TX-00000001, TX-00000002, ...
    for i, tx in enumerate(sorted(txs, key=lambda t: t.t0), start=1):
        tx.tx_id = f"TX-{i:08d}"

    events.sort(key=lambda e: e[0])                     # ordre d'ARRIVÉE (les retards sont décalés)
    events = events[:n_target]

    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    with out.open("w", encoding="utf-8", newline="\n") as f:
        for _, event_time, tx, status, _, _ in events:
            f.write(json.dumps(tx.event(status, event_time), ensure_ascii=False) + "\n")

    status_counts = Counter(e[3] for e in events)
    tx_in_file = {e[2].tx_id for e in events}
    stats = {
        "n_events": len(events),
        "n_transactions": len(tx_in_file),
        "n_late_events": sum(1 for e in events if e[5] and not e[4]),
        "n_duplicate_events": sum(1 for e in events if e[4]),
        "status_counts": dict(sorted(status_counts.items())),
        "type_counts": dict(Counter(e[2].type for e in events if e[3] == "INITIATED" and not e[4])),
        "first_event_time": iso(min(e[1] for e in events)),
        "last_event_time": iso(max(e[1] for e in events)),
        "scenario_transactions": dict(Counter(t.scenario for t in scen_txs)),
    }
    truth = {"generator": "producer.py (SahlPay)", "mode": "file", "seed": args.seed,
             "output": out.name, **truth, "stats": stats}
    Path(args.truth).write_text(json.dumps(truth, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")

    print(f"{stats['n_events']} événements écrits dans {out}")
    print(f"  transactions        : {stats['n_transactions']}")
    print(f"  événements en retard: {stats['n_late_events']} "
          f"({100 * stats['n_late_events'] / stats['n_events']:.1f} %)")
    print(f"  doublons            : {stats['n_duplicate_events']} "
          f"({100 * stats['n_duplicate_events'] / stats['n_events']:.1f} %)")
    print(f"  statuts             : {stats['status_counts']}")
    print(f"  période             : {stats['first_event_time']} -> {stats['last_event_time']}")
    print(f"  scénarios injectés  : {stats['scenario_transactions']} (vérité terrain : {args.truth})")


class KafkaScenarios:
    """Acteurs des scénarios de fraude en mode streaming, injectés au fil de l'eau."""

    def __init__(self, world: World):
        rng = world.rng
        self.world = world
        self.shared = []
        for _ in range(2):
            dev, accounts = world.new_device(), world.pick_wallets(rng.randint(12, 18))
            world.reserved.update(accounts)
            self.shared.append((dev, accounts))
        self.rings = []
        for _ in range(3):
            ring = world.pick_wallets(3)
            world.reserved.update(ring)
            self.rings.append((ring, round(rng.uniform(1500, 4800), -1)))
        self.collectors = world.pick_wallets(3)
        world.reserved.update(self.collectors)

    def truth(self) -> dict:
        return {
            "shared_devices": [{"device_id": d, "wallets": sorted(a), "n_wallets": len(a)} for d, a in self.shared],
            "circular_rings": [{"wallets": r, "cycle": " -> ".join(r + r[:1]), "base_amount_mad": b}
                               for r, b in self.rings],
            "collectors": [{"wallet": c} for c in self.collectors],
        }

    def maybe(self, t0: float, tx_heap: list, seq) -> Tx | None:
        rng, world = self.world.rng, self.world
        u = rng.random()
        if u < 0.012:                                   # transaction via un appareil partagé
            dev, accounts = rng.choice(self.shared)
            return world.normal_tx(t0, payer=rng.choice(accounts), device=dev, scenario="shared_device")
        if u < 0.022:                                   # petit virement vers un compte collecteur
            c = rng.choice(self.collectors)
            (s,) = world.pick_wallets(1, exclude=[c])
            return world.p2p(t0, s, c, rng.uniform(20, 150), channel=rng.choice(["APP", "APP", "USSD"]),
                             scenario="collector")
        if u < 0.025:                                   # un cycle A -> B -> C -> A
            ring, base = rng.choice(self.rings)
            first, t, amount = None, t0, base
            for i, (src, dst) in enumerate(zip(ring, ring[1:] + ring[:1])):
                amount = round(amount * rng.uniform(0.97, 0.995), 2)
                tx = world.p2p(t, src, dst, amount, scenario="circular_ring")
                if i == 0:
                    first = tx
                else:
                    heapq.heappush(tx_heap, (t, next(seq), tx))
                t += rng.uniform(20, 120)
            return first
        return None


def run_kafka(args, world: World) -> None:
    try:
        from kafka import KafkaProducer
    except ImportError:
        sys.exit("Le mode kafka nécessite la bibliothèque kafka-python : pip install kafka-python")

    rng = world.rng
    producer = KafkaProducer(
        bootstrap_servers=[s.strip() for s in args.bootstrap.split(",")],
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        acks="all", linger_ms=20, retries=5,
    )
    scenarios = KafkaScenarios(world)
    Path(args.truth).write_text(json.dumps({"generator": "producer.py (SahlPay)", "mode": "kafka",
                                            "seed": args.seed, **scenarios.truth()}, indent=2) + "\n",
                                encoding="utf-8")

    # Identifiants uniques d'un lancement à l'autre : le prochain numéro est mémorisé dans un petit
    # fichier d'état. Sans cela, un redémarrage du générateur repartirait de TX-00000001 et ses
    # événements seraient pris pour des doublons (même tx_id, même status) par le pipeline.
    state_path = Path(args.tx_state)
    first_id = args.tx_start
    if first_id is None:
        try:
            first_id = int(json.loads(state_path.read_text(encoding="utf-8"))["next_tx_id"])
        except (OSError, ValueError, KeyError):
            first_id = 1
    last_id = first_id - 1

    def save_state(margin: int) -> None:
        # marge : numéros attribués depuis la dernière sauvegarde si le processus est tué
        state_path.write_text(json.dumps({"next_tx_id": last_id + 1 + margin}) + "\n", encoding="utf-8")

    tx_ids, seq = itertools.count(first_id), itertools.count()
    heap: list = []        # (heure d'envoi, seq, event_time, tx, status, doublon, retard)
    tx_heap: list = []     # transactions de scénario planifiées dans le futur
    tx_rate = args.rate / EVENTS_PER_TX
    start = time.time()
    next_tx, sent, stats = start, 0, Counter()

    def schedule(tx: Tx) -> None:
        nonlocal last_id
        last_id = next(tx_ids)
        tx.tx_id = f"TX-{last_id:08d}"
        for event_time, status in world.expand(tx, reversal_delay=(30.0, 600.0)):
            late = rng.random() < LATE_RATE
            send_at = event_time + (rng.uniform(LATE_MIN_S, LATE_MAX_S) if late else 0.0)
            heapq.heappush(heap, (send_at, next(seq), event_time, tx, status, False, late))
            if rng.random() < DUP_RATE:
                heapq.heappush(heap, (send_at + rng.uniform(1.0, 30.0), next(seq), event_time, tx, status, True, late))

    print(f"Publication dans le topic '{args.topic}' ({args.bootstrap}) à ~{args.rate:g} événements/s "
          f"à partir de TX-{first_id:08d} — Ctrl+C pour arrêter", flush=True)
    save_state(5000)
    try:
        while True:
            now = time.time()
            while next_tx <= now:                       # arrivées de Poisson au débit demandé
                schedule(scenarios.maybe(next_tx, tx_heap, seq) or world.normal_tx(next_tx))
                next_tx += rng.expovariate(tx_rate)
            while tx_heap and tx_heap[0][0] <= now:
                schedule(heapq.heappop(tx_heap)[2])
            while heap and heap[0][0] <= now:
                _, _, event_time, tx, status, dup, late = heapq.heappop(heap)
                producer.send(args.topic, key=tx.tx_id, value=tx.event(status, event_time))
                sent += 1
                stats[status] += 1
                stats["doublons"] += dup
                stats["retards"] += late and not dup
                if sent % 1000 == 0:
                    save_state(5000)
                    print(f"  {sent} événements envoyés ({sent / (now - start):.1f}/s)", flush=True)
                if args.n and sent >= args.n:
                    raise StopIteration
            if args.duration and now - start >= args.duration:
                break
            time.sleep(0.005)
    except (KeyboardInterrupt, StopIteration):
        pass
    finally:
        producer.flush()
        producer.close()
        save_state(0)
        print(f"Terminé : {sent} événements envoyés en {time.time() - start:.0f} s — {dict(stats)}")


def load_merchants(path: str) -> list:
    text = Path(path).read_text(encoding="utf-8").strip()
    if text.startswith("["):
        return json.loads(text)
    return [json.loads(line) for line in text.splitlines() if line.strip()]


def main() -> None:
    p = argparse.ArgumentParser(description="Générateur de transactions SahlPay (fichier ou Kafka)")
    p.add_argument("--mode", choices=["file", "kafka"], required=True)
    p.add_argument("--n", type=int, default=None,
                   help="file : nombre d'événements à écrire (défaut 50000) ; kafka : arrêt après N événements")
    p.add_argument("--out", default=str(DATA / "transactions_history.jsonl"), help="fichier de sortie (mode file)")
    p.add_argument("--merchants", default=str(DATA / "merchants.json"), help="référentiel des commerçants")
    p.add_argument("--truth", default=None, help="fichier JSON décrivant les scénarios injectés")
    p.add_argument("--start", default="2026-11-01T00:00:00Z", help="début de l'historique (mode file)")
    p.add_argument("--days", type=int, default=14, help="durée de l'historique en jours (mode file)")
    p.add_argument("--rate", type=float, default=20.0, help="événements par seconde (mode kafka)")
    p.add_argument("--duration", type=float, default=0, help="durée max en secondes (mode kafka)")
    p.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092"))
    p.add_argument("--topic", default="transactions")
    p.add_argument("--tx-start", type=int, default=None,
                   help="kafka : premier numéro de transaction (défaut : suite du lancement précédent)")
    p.add_argument("--tx-state", default=str(DATA / ".producer_kafka_state.json"),
                   help="kafka : fichier mémorisant le prochain numéro de transaction")
    p.add_argument("--wallets", type=int, default=5000, help="nombre de portefeuilles simulés")
    p.add_argument("--seed", type=int, default=42)
    args = p.parse_args()

    if args.n is None:
        args.n = 50000 if args.mode == "file" else 0
    if args.truth is None:
        name = "injected_scenarios.json" if args.mode == "file" else "injected_scenarios_kafka.json"
        args.truth = str(Path(args.out).parent / name) if args.mode == "file" else str(DATA / name)

    world = World(random.Random(args.seed), load_merchants(args.merchants), args.wallets)
    if args.mode == "file":
        run_file(args, world)
    else:
        run_kafka(args, world)


if __name__ == "__main__":
    main()
