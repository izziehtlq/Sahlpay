#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Génère le référentiel statique des commerçants SahlPay : data/merchants.json
(300 commerçants, un objet JSON par ligne -> lisible directement par spark.read.json).

Champs : merchant_id, name, city, category, latitude, longitude.
Le tirage est déterministe (graine fixe) : le fichier est reproductible.

Usage : python scripts/generate_merchants.py [--n 300] [--seed 7] [--out data/merchants.json]
"""
import argparse
import json
import random
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

# ville : (latitude, longitude, poids)
CITIES = {
    "Casablanca": (33.5731, -7.5898, 0.28),
    "Rabat": (34.0209, -6.8416, 0.13),
    "Marrakech": (31.6295, -7.9811, 0.12),
    "Fes": (34.0331, -5.0003, 0.10),
    "Tanger": (35.7595, -5.8340, 0.10),
    "Agadir": (30.4278, -9.5981, 0.08),
    "Meknes": (33.8935, -5.5473, 0.06),
    "Oujda": (34.6814, -1.9086, 0.05),
    "Kenitra": (34.2610, -6.5802, 0.04),
    "Tetouan": (35.5889, -5.3626, 0.04),
}

# catégorie : (poids, préfixes possibles du nom commercial)
CATEGORIES = {
    "epicerie": (0.24, ["Epicerie", "Hanout", "Superette"]),
    "restauration": (0.18, ["Cafe", "Restaurant", "Snack"]),
    "carburant": (0.10, ["Station", "Station-service"]),
    "telecom": (0.10, ["Telecom Shop", "Point Recharge", "GSM Center"]),
    "pharmacie": (0.10, ["Pharmacie", "Parapharmacie"]),
    "e-commerce": (0.10, ["E-boutique", "Shop en ligne", "Market online"]),
    "transport": (0.08, ["Taxi", "Transport", "Navette"]),
    "habillement": (0.10, ["Boutique", "Mode", "Pret-a-porter"]),
}

NAMES = [
    "Al Amal", "Al Baraka", "Atlas", "Annour", "Assalam", "Al Wafa", "Ibn Sina",
    "Zitoun", "Andalous", "Al Fath", "Saada", "Yasmine", "Riad", "Argane", "Oasis",
    "Medina", "Bab Al Bahr", "Nakhil", "Al Majd", "Chifa", "Al Khair", "Tafilalet",
    "Ouarzazate", "Rif", "Sahara", "Al Ward", "Nour", "Firdaous", "Al Hikma", "Marjane Bleu",
]


def main() -> None:
    parser = argparse.ArgumentParser(description="Génère data/merchants.json")
    parser.add_argument("--n", type=int, default=300, help="nombre de commerçants (défaut 300)")
    parser.add_argument("--seed", type=int, default=7, help="graine aléatoire (défaut 7)")
    parser.add_argument("--out", default=str(ROOT / "data" / "merchants.json"))
    args = parser.parse_args()

    rng = random.Random(args.seed)
    cities = list(CITIES)
    city_w = [CITIES[c][2] for c in cities]
    cats = list(CATEGORIES)
    cat_w = [CATEGORIES[c][0] for c in cats]

    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    used_names = set()
    with out.open("w", encoding="utf-8", newline="\n") as f:
        for i in range(1, args.n + 1):
            city = rng.choices(cities, city_w)[0]
            category = rng.choices(cats, cat_w)[0]
            prefix = rng.choice(CATEGORIES[category][1])
            name = f"{prefix} {rng.choice(NAMES)}"
            while name in used_names:  # noms uniques : on ajoute un numéro d'enseigne
                name = f"{prefix} {rng.choice(NAMES)} {rng.randint(2, 99)}"
            used_names.add(name)
            lat, lon, _ = CITIES[city]
            merchant = {
                "merchant_id": f"M-{i:03d}",
                "name": name,
                "city": city,
                "category": category,
                "latitude": round(lat + rng.uniform(-0.05, 0.05), 6),
                "longitude": round(lon + rng.uniform(-0.05, 0.05), 6),
            }
            f.write(json.dumps(merchant, ensure_ascii=False) + "\n")
    print(f"{args.n} commerçants écrits dans {out}")


if __name__ == "__main__":
    main()
