from __future__ import annotations

import argparse
import random
import time
from datetime import datetime, timedelta
from pathlib import Path

import pandas as pd
from faker import Faker

# Catalogue e-commerce réaliste : (product_id, product_name, category, prix_base_eur)
PRODUCT_CATALOG: list[tuple[str, str, str, float]] = [
    # Électronique
    ("PROD-001", "Smartphone Nova X12", "Électronique", 699.99),
    ("PROD-002", "Casque Audio Sans-Fil ANC", "Électronique", 189.90),
    ("PROD-003", "Montre Connectée Pulse 5", "Électronique", 249.00),
    ("PROD-004", "Clavier Mécanique Compact", "Électronique", 94.50),
    ("PROD-005", "SSD Externe NVMe 1 To", "Électronique", 119.99),
    ("PROD-006", "Écouteurs Bluetooth Pro", "Électronique", 129.00),
    # Mode & Accessoires
    ("PROD-007", "Veste Imperméable Urbaine", "Mode & Accessoires", 119.00),
    ("PROD-008", "Baskets Running Aero", "Mode & Accessoires", 99.90),
    ("PROD-009", "Sac à Dos Ordinateur 20L", "Mode & Accessoires", 64.90),
    ("PROD-010", "Montre Classique Cuir", "Mode & Accessoires", 149.00),
    ("PROD-011", "Lunettes de Soleil Polarisées", "Mode & Accessoires", 59.00),
    ("PROD-012", "Pull Mérinos Col Rond", "Mode & Accessoires", 79.90),
    # Maison & Jardin
    ("PROD-013", "Machine à Café Expresso", "Maison & Jardin", 279.00),
    ("PROD-014", "Robot Aspirateur SmartClean", "Maison & Jardin", 349.00),
    ("PROD-015", "Lampe de Bureau LED Dimmable", "Maison & Jardin", 44.90),
    ("PROD-016", "Ensemble Poêles Antiadhésives", "Maison & Jardin", 89.90),
    ("PROD-017", "Purificateur d'Air Compact", "Maison & Jardin", 139.00),
    ("PROD-018", "Coussin Ergonomique Mémoire", "Maison & Jardin", 39.90),
    # Sports & Loisirs
    ("PROD-019", "Tapis de Yoga Antidérapant", "Sports & Loisirs", 34.90),
    ("PROD-020", "Paire d'Haltères Réglables", "Sports & Loisirs", 129.00),
    ("PROD-021", "Gourde Isotherme 750 ml", "Sports & Loisirs", 24.90),
    ("PROD-022", "Sac de Couchage Trekking", "Sports & Loisirs", 89.00),
    ("PROD-023", "Montre GPS Outdoor", "Sports & Loisirs", 299.00),
    ("PROD-024", "Bande de Résistance Kit x5", "Sports & Loisirs", 29.90),
    # Beauté & Santé
    ("PROD-025", "Sérum Vitamine C 30 ml", "Beauté & Santé", 28.50),
    ("PROD-026", "Crème Hydratante Bio 50 ml", "Beauté & Santé", 22.90),
    ("PROD-027", "Brosse à Dents Électrique", "Beauté & Santé", 69.90),
    ("PROD-028", "Parfum Eau de Toilette 100 ml", "Beauté & Santé", 74.00),
    ("PROD-029", "Sèche-Cheveux Ionique Pro", "Beauté & Santé", 84.90),
    ("PROD-030", "Diffuseur d'Huiles Essentielles", "Beauté & Santé", 39.90),
    # Livres & Médias
    ("PROD-031", "Guide Pratique Apache Spark", "Livres & Médias", 45.00),
    ("PROD-032", "Python pour la Data Science", "Livres & Médias", 39.90),
    ("PROD-033", "Architecture Data Moderne", "Livres & Médias", 49.00),
    ("PROD-034", "Roman Best-Seller Poche", "Livres & Médias", 9.90),
    ("PROD-035", "Bande Dessinée Collector", "Livres & Médias", 24.50),
    ("PROD-036", "Vinyle Édition Limitée", "Livres & Médias", 32.00),
]

PAYMENT_METHODS = ["Carte Bancaire", "PayPal", "Apple Pay", "Virement"]
PAYMENT_WEIGHTS = [0.62, 0.20, 0.12, 0.06]

STATUSES = ["completed", "refunded", "cancelled"]
STATUS_WEIGHTS = [0.92, 0.05, 0.03]

QUANTITIES = [1, 2, 3, 4, 5]
QUANTITY_WEIGHTS = [0.55, 0.24, 0.11, 0.06, 0.04]

# Colonnes ciblées pour l'injection de valeurs nulles
NULLABLE_CRITICAL_COLS = [
    "category",
    "product_name",
    "unit_price",
    "quantity",
    "transaction_date",
]
NULLABLE_OPTIONAL_COLS = ["customer_id", "customer_city", "payment_method"]


def build_reference_pools(fake: Faker, num_cities: int = 120) -> list[str]:
    """Pré-génère une liste de villes françaises via Faker pour accélérer la génération."""
    cities = {fake.city() for _ in range(num_cities * 2)}
    return sorted(list(cities)[:num_cities])


def generate_transactions(
    total_rows: int,
    duplicate_rate: float,
    null_rate: float,
    invalid_rate: float,
    days_back: int,
    seed: int,
) -> tuple[pd.DataFrame, dict[str, int]]:
    """Construit le DataFrame de transactions avec anomalies contrôlées."""
    random.seed(seed)
    Faker.seed(seed)
    fake = Faker("fr_FR")

    cities = build_reference_pools(fake)
    end_dt = datetime.now().replace(microsecond=0)
    total_seconds = days_back * 24 * 3600

    # Répartition base unique vs doublons exacts pour atteindre exactement total_rows
    num_duplicates = int(round(total_rows * duplicate_rate))
    num_unique = total_rows - num_duplicates

    # Pré-allocation de listes Python (très rapide même pour 100 000+ lignes)
    transaction_ids: list[str | None] = [None] * num_unique
    transaction_dates: list[str | None] = [None] * num_unique
    customer_ids: list[str | None] = [None] * num_unique
    customer_cities: list[str | None] = [None] * num_unique
    categories: list[str | None] = [None] * num_unique
    product_ids: list[str | None] = [None] * num_unique
    product_names: list[str | None] = [None] * num_unique
    quantities: list[int | None] = [None] * num_unique
    unit_prices: list[float | None] = [None] * num_unique
    payment_methods: list[str | None] = [None] * num_unique
    statuses: list[str] = [""] * num_unique

    catalog_size = len(PRODUCT_CATALOG)
    city_count = len(cities)
    rand = random.random
    randint = random.randint
    choices = random.choices

    sampled_payments = choices(PAYMENT_METHODS, weights=PAYMENT_WEIGHTS, k=num_unique)
    sampled_statuses = choices(STATUSES, weights=STATUS_WEIGHTS, k=num_unique)
    sampled_quantities = choices(QUANTITIES, weights=QUANTITY_WEIGHTS, k=num_unique)

    for i in range(num_unique):
        prod_id, prod_name, category, base_price = PRODUCT_CATALOG[randint(0, catalog_size - 1)]
        offset_sec = randint(0, total_seconds)
        txn_dt = end_dt - timedelta(seconds=offset_sec)

        # Variation réaliste du prix unitaire (promotion / ajustement ±10 %)
        price = round(base_price * (0.90 + rand() * 0.20), 2)

        transaction_ids[i] = f"TXN-{i + 1:06d}"
        transaction_dates[i] = txn_dt.strftime("%Y-%m-%d %H:%M:%S")
        customer_ids[i] = f"CUST-{randint(1, 15000):05d}"
        customer_cities[i] = cities[randint(0, city_count - 1)]
        categories[i] = category
        product_ids[i] = prod_id
        product_names[i] = prod_name
        quantities[i] = sampled_quantities[i]
        unit_prices[i] = price
        payment_methods[i] = sampled_payments[i]
        statuses[i] = sampled_statuses[i]

    df = pd.DataFrame(
        {
            "transaction_id": transaction_ids,
            "transaction_date": transaction_dates,
            "customer_id": customer_ids,
            "customer_city": customer_cities,
            "category": categories,
            "product_id": product_ids,
            "product_name": product_names,
            "quantity": pd.Series(quantities, dtype="Int64"),
            "unit_price": unit_prices,
            "payment_method": payment_methods,
            "status": statuses,
        }
    )

    # Injection de valeurs nulles (critiques + optionnelles)
    num_null_rows = int(round(num_unique * null_rate))
    all_nullable_cols = NULLABLE_CRITICAL_COLS + NULLABLE_OPTIONAL_COLS
    null_indices = random.sample(range(num_unique), k=min(num_null_rows, num_unique))
    for idx in null_indices:
        col = random.choice(all_nullable_cols)
        df.at[idx, col] = pd.NA

    # Injection de quelques valeurs numériques aberrantes (quantité <= 0 ou prix <= 0)
    num_invalid_rows = int(round(num_unique * invalid_rate))
    remaining_indices = list(set(range(num_unique)) - set(null_indices))
    invalid_indices = random.sample(remaining_indices, k=min(num_invalid_rows, len(remaining_indices)))
    for idx in invalid_indices:
        if rand() < 0.5:
            df.at[idx, "quantity"] = random.choice([0, -1, -2])
        else:
            df.at[idx, "unit_price"] = round(-abs(float(df.at[idx, "unit_price"])), 2)

    # Injection de doublons exacts puis mélange aléatoire
    if num_duplicates > 0:
        dup_sample = df.sample(n=num_duplicates, random_state=seed, replace=False)
        df = pd.concat([df, dup_sample], ignore_index=True)

    df = df.sample(frac=1.0, random_state=seed).reset_index(drop=True)

    stats = {
        "unique_rows": num_unique,
        "injected_duplicates": num_duplicates,
        "injected_null_cells": int(df.isna().sum().sum()),
        "rows_with_nulls": int(df.isna().any(axis=1).sum()),
        "injected_invalid_numeric": num_invalid_rows,
        "total_rows": len(df),
    }
    return df, stats


def parse_args() -> argparse.Namespace:
    """Parse les arguments en ligne de commande."""
    project_root = Path(__file__).resolve().parent.parent
    default_output = project_root / "data" / "raw" / "transactions.csv"

    parser = argparse.ArgumentParser(
        description="Génère un jeu de données e-commerce réaliste au format CSV."
    )
    parser.add_argument(
        "--rows",
        type=int,
        default=100_000,
        help="Nombre total de lignes à générer, doublons inclus (défaut : 100000).",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=default_output,
        help=f"Chemin du fichier CSV de sortie (défaut : {default_output}).",
    )
    parser.add_argument(
        "--duplicate-rate",
        type=float,
        default=0.025,
        help="Proportion de doublons exacts injectés (défaut : 0.025 = 2.5%%).",
    )
    parser.add_argument(
        "--null-rate",
        type=float,
        default=0.02,
        help="Proportion de lignes contenant une valeur nulle (défaut : 0.02 = 2%%).",
    )
    parser.add_argument(
        "--invalid-rate",
        type=float,
        default=0.003,
        help="Proportion de lignes avec quantité/prix invalide (défaut : 0.003 = 0.3%%).",
    )
    parser.add_argument(
        "--days-back",
        type=int,
        default=90,
        help="Plage temporelle des transactions en jours (défaut : 90).",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=42,
        help="Graine aléatoire pour la reproductibilité (défaut : 42).",
    )
    return parser.parse_args()


def main() -> None:
    """Point d'entrée principal du générateur de données."""
    args = parse_args()
    start = time.perf_counter()

    print(f"[INFO] Génération de {args.rows:,} transactions e-commerce...".replace(",", " "))
    df, stats = generate_transactions(
        total_rows=args.rows,
        duplicate_rate=args.duplicate_rate,
        null_rate=args.null_rate,
        invalid_rate=args.invalid_rate,
        days_back=args.days_back,
        seed=args.seed,
    )

    args.output.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(args.output, index=False, encoding="utf-8", na_rep="")

    elapsed = time.perf_counter() - start
    file_size_mb = args.output.stat().st_size / (1024 * 1024)

    print("\n" + "=" * 62)
    print("  RÉSUMÉ DE LA GÉNÉRATION DES DONNÉES")
    print("=" * 62)
    print(f"  Fichier généré            : {args.output}")
    print(f"  Taille du fichier         : {file_size_mb:.2f} Mo")
    print(f"  Lignes totales écrites    : {stats['total_rows']:,}".replace(",", " "))
    print(f"  Transactions uniques      : {stats['unique_rows']:,}".replace(",", " "))
    print(f"  Doublons exacts injectés  : {stats['injected_duplicates']:,}".replace(",", " "))
    print(f"  Lignes avec valeurs nulles: {stats['rows_with_nulls']:,}".replace(",", " "))
    print(f"  Valeurs invalides (<= 0)  : {stats['injected_invalid_numeric']:,}".replace(",", " "))
    print(f"  Durée de génération       : {elapsed:.2f} s")
    print("=" * 62)


if __name__ == "__main__":
    main()
