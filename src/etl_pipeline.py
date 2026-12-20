from __future__ import annotations

import argparse
import logging
import os
import time
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# Schéma explicite (bonne pratique Spark : évite le surcoût de inferSchema=True)
TRANSACTIONS_SCHEMA = StructType(
    [
        StructField("transaction_id", StringType(), True),
        StructField("transaction_date", TimestampType(), True),
        StructField("customer_id", StringType(), True),
        StructField("customer_city", StringType(), True),
        StructField("category", StringType(), True),
        StructField("product_id", StringType(), True),
        StructField("product_name", StringType(), True),
        StructField("quantity", IntegerType(), True),
        StructField("unit_price", DoubleType(), True),
        StructField("payment_method", StringType(), True),
        StructField("status", StringType(), True),
    ]
)

CRITICAL_COLUMNS = [
    "transaction_id",
    "transaction_date",
    "category",
    "product_id",
    "product_name",
    "quantity",
    "unit_price",
]

OPTIONAL_COLUMNS = ["customer_id", "customer_city", "payment_method"]


def configure_logging() -> logging.Logger:
    """Configure un logger lisible et horodaté."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)-7s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    return logging.getLogger("ecommerce_etl")


def create_spark_session(master_url: str, app_name: str = "Projet-Spark-BigData") -> SparkSession:
    """Initialise la session Spark connectée au cluster Standalone."""
    spark = (
        SparkSession.builder.appName(app_name)
        .master(master_url)
        # Dimensionnement adapté à un cluster léger (1 Go RAM max par conteneur)
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def extract_transactions(spark: SparkSession, input_path: str, logger: logging.Logger) -> DataFrame:
    """Lit le fichier CSV brut avec le schéma explicite."""
    logger.info("Extraction des données depuis : %s", input_path)
    df = (
        spark.read.option("header", True)
        .option("mode", "PERMISSIVE")
        .option("encoding", "UTF-8")
        .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
        .schema(TRANSACTIONS_SCHEMA)
        .csv(input_path)
    )
    return df


def transform_transactions(raw_df: DataFrame, logger: logging.Logger) -> tuple[DataFrame, dict[str, float]]:
    """Nettoie, enrichit et calcule les métriques de qualité des données."""
    raw_count = raw_df.count()
    logger.info("Lignes brutes lues : %s", f"{raw_count:,}".replace(",", " "))

    # Comptage des valeurs nulles par colonne avant nettoyage
    null_counts_row = (
        raw_df.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in raw_df.columns])
        .first()
        .asDict()
    )
    non_zero_nulls = {col: int(cnt) for col, cnt in null_counts_row.items() if cnt and cnt > 0}
    logger.info("Valeurs nulles détectées (brut) : %s", non_zero_nulls)

    # 1. Suppression des doublons exacts
    dedup_df = raw_df.dropDuplicates()
    after_dedup_count = dedup_df.count()
    exact_duplicates_removed = raw_count - after_dedup_count

    # 2. Suppression des lignes avec valeurs nulles sur les colonnes critiques
    non_null_df = dedup_df.dropna(subset=CRITICAL_COLUMNS)
    after_null_count = non_null_df.count()
    null_rows_removed = after_dedup_count - after_null_count

    # 3. Imputation des colonnes dimensionnelles optionnelles
    imputed_df = non_null_df.fillna("INCONNU", subset=OPTIONAL_COLUMNS)

    # 4. Filtrage des anomalies numériques (quantité <= 0 ou prix <= 0)
    valid_numeric_df = imputed_df.filter((F.col("quantity") > 0) & (F.col("unit_price") > 0))
    after_numeric_count = valid_numeric_df.count()
    invalid_numeric_removed = after_null_count - after_numeric_count

    # 5. Conservation des transactions finalisées (calcul du CA net)
    completed_df = valid_numeric_df.filter(F.col("status") == "completed")
    clean_count = completed_df.count()
    non_completed_removed = after_numeric_count - clean_count

    # 6. Enrichissement : date, année, mois et montant total par ligne
    enriched_df = (
        completed_df.withColumn("sale_date", F.to_date(F.col("transaction_date")))
        .withColumn("year", F.year(F.col("transaction_date")))
        .withColumn("month", F.month(F.col("transaction_date")))
        .withColumn("total_amount", F.round(F.col("quantity") * F.col("unit_price"), 2))
    )

    retention_pct = (clean_count / raw_count * 100.0) if raw_count > 0 else 0.0
    metrics = {
        "raw_count": raw_count,
        "exact_duplicates_removed": exact_duplicates_removed,
        "null_rows_removed": null_rows_removed,
        "invalid_numeric_removed": invalid_numeric_removed,
        "non_completed_removed": non_completed_removed,
        "clean_count": clean_count,
        "retention_pct": retention_pct,
    }
    return enriched_df, metrics


def build_revenue_by_category(clean_df: DataFrame, global_revenue: float) -> DataFrame:
    """Calcule le chiffre d'affaires, le volume et la part de marché par catégorie."""
    safe_total = global_revenue if global_revenue > 0 else 1.0
    return (
        clean_df.groupBy("category")
        .agg(
            F.round(F.sum("total_amount"), 2).alias("total_revenue"),
            F.count("transaction_id").alias("total_transactions"),
            F.sum("quantity").alias("total_units_sold"),
            F.round(F.avg("total_amount"), 2).alias("avg_basket"),
        )
        .withColumn("revenue_share_pct", F.round(F.col("total_revenue") / F.lit(safe_total) * 100.0, 2))
        .orderBy(F.col("total_revenue").desc())
    )


def build_top_10_products(clean_df: DataFrame) -> DataFrame:
    """Identifie les 10 produits générant le plus de chiffre d'affaires."""
    return (
        clean_df.groupBy("product_id", "product_name", "category")
        .agg(
            F.round(F.sum("total_amount"), 2).alias("total_revenue"),
            F.sum("quantity").alias("total_units_sold"),
            F.count("transaction_id").alias("total_transactions"),
        )
        .orderBy(F.col("total_revenue").desc())
        .limit(10)
    )


def build_daily_sales(clean_df: DataFrame) -> DataFrame:
    """Agrège les ventes quotidiennes sur toute la période."""
    return (
        clean_df.groupBy("sale_date", "year", "month")
        .agg(
            F.round(F.sum("total_amount"), 2).alias("total_revenue"),
            F.count("transaction_id").alias("total_transactions"),
            F.sum("quantity").alias("total_units_sold"),
            F.round(F.avg("total_amount"), 2).alias("avg_basket"),
        )
        .orderBy(F.col("sale_date").asc())
    )


def save_parquet(df: DataFrame, output_path: str, logger: logging.Logger, partition_cols: list[str] | None = None) -> None:
    """Sauvegarde un DataFrame en format Parquet (mode overwrite, compression Snappy)."""
    logger.info("Sauvegarde Parquet -> %s", output_path)
    writer = df.write.mode("overwrite")
    if partition_cols:
        writer = writer.partitionBy(*partition_cols)
    writer.parquet(output_path)


def print_summary(
    metrics: dict[str, float],
    global_revenue: float,
    revenue_by_category: DataFrame,
    top_10_products: DataFrame,
    daily_sales: DataFrame,
    elapsed_sec: float,
) -> None:
    """Affiche un rapport clair et lisible dans le terminal."""
    print("\n" + "=" * 78)
    print("  RAPPORT D'EXÉCUTION DU PIPELINE ETL APACHE SPARK")
    print("=" * 78)
    print(f"  Lignes brutes lues              : {int(metrics['raw_count']):,}".replace(",", " "))
    print(f"  Doublons exacts supprimés       : {int(metrics['exact_duplicates_removed']):,}".replace(",", " "))
    print(f"  Lignes avec nulls critiques     : {int(metrics['null_rows_removed']):,}".replace(",", " "))
    print(f"  Lignes numériques invalides     : {int(metrics['invalid_numeric_removed']):,}".replace(",", " "))
    print(f"  Commandes annulées / remboursées: {int(metrics['non_completed_removed']):,}".replace(",", " "))
    print(f"  Lignes valides conservées       : {int(metrics['clean_count']):,} ({metrics['retention_pct']:.2f} %)".replace(",", " "))
    print(f"  Chiffre d'affaires net global   : {global_revenue:,.2f} EUR".replace(",", " "))
    print(f"  Temps total d'exécution Spark   : {elapsed_sec:.2f} s")
    print("=" * 78)

    print("\n--- Chiffre d'affaires par catégorie ---")
    revenue_by_category.show(truncate=False)

    print("--- Top 10 des produits (par chiffre d'affaires) ---")
    top_10_products.show(10, truncate=False)

    print("--- Ventes par jour (10 derniers jours) ---")
    daily_sales.orderBy(F.col("sale_date").desc()).limit(10).orderBy(F.col("sale_date").asc()).show(10, truncate=False)


def parse_args() -> argparse.Namespace:
    """Parse les arguments CLI du pipeline."""
    default_master = os.getenv("SPARK_MASTER_URL", "spark://spark-master:7077")
    parser = argparse.ArgumentParser(description="Pipeline ETL PySpark e-commerce.")
    parser.add_argument(
        "--master",
        default=default_master,
        help=f"URL du master Spark (défaut : {default_master}).",
    )
    parser.add_argument(
        "--input",
        default="data/raw/transactions.csv",
        help="Chemin vers le fichier CSV source.",
    )
    parser.add_argument(
        "--output",
        default="data/processed",
        help="Dossier de destination des fichiers Parquet.",
    )
    return parser.parse_args()


def main() -> None:
    """Orchestre l'exécution complète du pipeline ETL."""
    args = parse_args()
    logger = configure_logging()
    start_time = time.perf_counter()

    input_path = str(Path(args.input))
    output_dir = Path(args.output)

    logger.info("Démarrage du pipeline ETL (master=%s)", args.master)
    spark = create_spark_session(master_url=args.master)
    clean_df: DataFrame | None = None

    try:
        raw_df = extract_transactions(spark, input_path, logger)
        clean_df, metrics = transform_transactions(raw_df, logger)
        clean_df.cache()

        # Calcul du CA global pour la part de chaque catégorie
        global_revenue_row = clean_df.agg(F.round(F.sum("total_amount"), 2).alias("total")).first()
        global_revenue = float(global_revenue_row["total"] or 0.0)

        # Calcul des 3 tables analytiques (couche Gold)
        revenue_by_category = build_revenue_by_category(clean_df, global_revenue)
        top_10_products = build_top_10_products(clean_df)
        daily_sales = build_daily_sales(clean_df)

        # Sauvegarde en Parquet (Snappy) : couche Silver + tables Gold
        save_parquet(
            clean_df,
            str(output_dir / "transactions_clean"),
            logger,
            partition_cols=["year", "month"],
        )
        save_parquet(
            revenue_by_category.coalesce(1),
            str(output_dir / "revenue_by_category"),
            logger,
        )
        save_parquet(
            top_10_products.coalesce(1),
            str(output_dir / "top_10_products"),
            logger,
        )
        save_parquet(
            daily_sales.coalesce(1),
            str(output_dir / "daily_sales"),
            logger,
        )

        elapsed_sec = time.perf_counter() - start_time
        print_summary(
            metrics=metrics,
            global_revenue=global_revenue,
            revenue_by_category=revenue_by_category,
            top_10_products=top_10_products,
            daily_sales=daily_sales,
            elapsed_sec=elapsed_sec,
        )
        logger.info("Pipeline ETL terminé avec succès.")
    finally:
        if clean_df is not None:
            clean_df.unpersist()
        spark.stop()
        logger.info("Session Spark fermée proprement.")


if __name__ == "__main__":
    main()
