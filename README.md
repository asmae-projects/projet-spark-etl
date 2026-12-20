# Pipeline ETL E-Commerce distribué avec Apache Spark & Docker

![Apache Spark](https://img.shields.io/badge/Apache%20Spark-3.5.5-E25A1C?logo=apachespark&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-3.5.5-3776AB?logo=python&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)
![PowerShell](https://img.shields.io/badge/Automation-PowerShell-5391FE?logo=powershell&logoColor=white)
![Format](https://img.shields.io/badge/Storage-Parquet%20%28Snappy%29-4B8BBE)

Projet **portfolio Data Engineering & DevOps** démontrant la conception, la conteneurisation et l'automatisation de bout en bout d'un pipeline ETL **Apache Spark** léger (optimisé pour tourner confortablement sur un PC personnel).

Il génère **100 000 transactions e-commerce réalistes** (avec doublons, valeurs nulles et anomalies numériques injectés volontairement), les nettoie en distribué sur un cluster **Spark Master / Worker** sous Docker, calcule des KPIs métier et exporte les tables analytiques en **Parquet** (compression Snappy).

---

## Compétences démontrées

- **Traitement distribué (Apache Spark / PySpark)** : schéma explicite (`StructType`), nettoyage de qualité de données, déduplication, mise en cache (`cache`/`unpersist`), agrégations analytiques et partitionnement Parquet.
- **Conteneurisation & DevOps (Docker Compose)** : orchestration d'un cluster Spark Standalone officiel (`apache/spark:3.5.5-python3`) avec healthcheck natif, réseau isolé, volumes partagés et **limites mémoire strictes (1 Go RAM par nœud)**.
- **Automatisation (PowerShell)** : exécution en une seule commande avec contrôle des prérequis, attente active via l'API REST du Spark Master (`/json/`), soumission automatique `spark-submit` et rapport d'exécution coloré.
- **Data Quality & Modeling** : suivi précis du taux de rétention, séparation couche brute (`raw`) / nettoyée (`transactions_clean`, Silver) / agrégée (Gold).

---

## Architecture du cluster Spark (Master / Worker)

Le cluster repose sur l'image officielle légère **`apache/spark:3.5.5-python3`** déployée via `docker-compose.yml` sur un réseau bridge dédié (`spark-net`).

```mermaid
flowchart LR
    subgraph Host["Machine locale (Windows / Linux)"]
        GEN["src/generate_data.py\n(Faker + pandas)"]
        RAW["data/raw/\ntransactions.csv\n(100 000 lignes)"]
        OUT["data/processed/\nParquet (Snappy)"]
        PS1["run_pipeline.ps1\n(Orchestration)"]
    end

    subgraph Cluster["Cluster Docker (spark-net)"]
        M["spark-master\nLimite : 1 Go RAM / 1 vCPU\nDaemon : 256 Mo | Driver : 512 Mo\nPorts : 7077 / 8080 / 4040"]
        W["spark-worker\nLimite : 1 Go RAM / 1 vCPU\nDaemon : 200 Mo | Executor : 512 Mo\nPort : 8081 | 2 cores"]
    end

    PS1 --> GEN
    GEN --> RAW
    PS1 -- "docker compose up -d" --> M
    M -- "Healthcheck OK" --> W
    PS1 -- "spark-submit" --> M
    M <--> |"RPC :7077"| W
    RAW -. "Volume ./data" .-> W
    W -. "Volume ./data" .-> OUT
```

### Optimisation mémoire (1 Go RAM max par conteneur)

Une erreur classique consiste à attribuer `1G` à l'exécuteur Spark dans un conteneur limité à `1g`, ce qui provoque un **OOM-Kill (Exit Code 137)** dès l'exécution d'un job. Ce projet dimensionne finement chaque processus JVM :

| Conteneur | Limite Docker | CPU | Heap Démon JVM | Mémoire allouée au job |
| :--- | :---: | :---: | :---: | :---: |
| **`spark-master`** | `1 Go` | `1.0` | `256 Mo` (`SPARK_DAEMON_MEMORY`) | `512 Mo` (driver `spark-submit`) |
| **`spark-worker`** | `1 Go` | `1.0` | `200 Mo` (`SPARK_DAEMON_MEMORY`) | `512 Mo` / `2 cores` (exécuteur) |

Les volumes montés dans les deux conteneurs :
- `./data:/opt/spark/work-dir/data` (lecture brute + écriture Parquet)
- `./src:/opt/spark/work-dir/src:ro` (scripts montés en **lecture seule**)

---

## Structure du projet

```text
projet-spark-etl/
├── data/
│   ├── raw/                     # Données sources générées (transactions.csv)
│   └── processed/               # Sorties Parquet générées par Spark
│       ├── transactions_clean/  # Couche Silver partitionnée (year / month)
│       ├── revenue_by_category/ # Gold : CA et parts de marché par catégorie
│       ├── top_10_products/     # Gold : Top 10 des produits
│       └── daily_sales/         # Gold : Ventes agrégées par jour
├── src/
│   ├── generate_data.py         # Génération synthétique réaliste (100 000 lignes)
│   └── etl_pipeline.py          # Pipeline ETL PySpark distribué
├── docker-compose.yml           # Définition du cluster Spark Master / Worker
├── requirements.txt             # Dépendances Python (pyspark, pandas, faker, pyarrow)
├── run_pipeline.ps1             # Script d'automatisation PowerShell de bout en bout
├── .gitignore                   # Exclusion des données générées et fichiers temporaires
└── README.md                    # Documentation du projet
```

---

## Étapes du pipeline ETL

### 1. Génération des données (`src/generate_data.py`)
- Génère **100 000 transactions e-commerce** sur les 90 derniers jours avec un catalogue de **36 produits** répartis sur **6 catégories** (`Électronique`, `Mode & Accessoires`, `Maison & Jardin`, `Sports & Loisirs`, `Beauté & Santé`, `Livres & Médias`) et des villes françaises générées avec `Faker("fr_FR")`.
- Injecte des anomalies contrôlées pour tester la robustesse du pipeline :
  - **2,5 %** de doublons exacts
  - **2,0 %** de lignes contenant une valeur nulle
  - **0,3 %** de valeurs numériques aberrantes (`quantity <= 0` ou `unit_price <= 0`)
  - Répartition réaliste des statuts (`completed`, `refunded`, `cancelled`)

### 2. Extraction (`Extract`)
- Lecture de `data/raw/transactions.csv` en **mode `PERMISSIVE`** avec un **schéma explicite (`StructType`)** pour éviter le surcoût de `inferSchema=True` et sécuriser les types (`TimestampType`, `IntegerType`, `DoubleType`).

### 3. Nettoyage & Enrichissement (`Transform`)
1. Comptage et journalisation des valeurs nulles par colonne sur les données brutes.
2. Suppression des **doublons exacts** (`dropDuplicates()`).
3. Suppression des lignes ayant une **valeur nulle sur les colonnes critiques** (`transaction_id`, `transaction_date`, `category`, `product_id`, `product_name`, `quantity`, `unit_price`).
4. Imputation à `"INCONNU"` sur les dimensions optionnelles (`customer_id`, `customer_city`, `payment_method`).
5. Rejet des **anomalies numériques** (`quantity <= 0` ou `unit_price <= 0`).
6. Filtrage sur les commandes **`completed`** pour calculer le chiffre d'affaires net.
7. Enrichissement : `sale_date`, `year`, `month`, `total_amount = round(quantity * unit_price, 2)`.
8. Mise en cache (`cache()`) du DataFrame nettoyé, partagé entre les agrégations, puis libération en fin de job (`unpersist()`).

### 4. Agrégations métier & Chargement (`Load`)
Toutes les sorties sont écrites en **Parquet (compression Snappy, mode `overwrite`)** dans `data/processed/` :

| Dossier de sortie | Couche | Contenu | Partitionnement |
| :--- | :---: | :--- | :---: |
| `revenue_by_category/` | Gold | `category`, `total_revenue`, `total_transactions`, `total_units_sold`, `avg_basket`, `revenue_share_pct` | 1 fichier |
| `top_10_products/` | Gold | `product_id`, `product_name`, `category`, `total_revenue`, `total_units_sold`, `total_transactions` | 1 fichier |
| `daily_sales/` | Gold | `sale_date`, `year`, `month`, `total_revenue`, `total_transactions`, `total_units_sold`, `avg_basket` | 1 fichier |
| `transactions_clean/` | Silver | Ensemble des transactions valides enrichies | `year` / `month` |

---

## Prérequis

- **Docker Desktop** démarré (avec Docker Compose v2 inclus)
- **Python 3.10+** (recommandé en local pour `generate_data.py` ; Spark tourne dans le conteneur Docker avec son propre environnement Python)
- **PowerShell 5.1+** (inclus sous Windows) ou PowerShell 7+

---

## Installation & Lancement rapide

### 1. Installer les dépendances Python locales

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

### 2. Lancer l'intégralité du pipeline en une commande (Windows)

```powershell
.\run_pipeline.ps1
```

Options disponibles :

```powershell
# Personnaliser le volume généré et arrêter automatiquement le cluster à la fin
.\run_pipeline.ps1 -Rows 100000 -TearDown

# Réutiliser le fichier data/raw/transactions.csv déjà présent
.\run_pipeline.ps1 -SkipGenerate
```

> **Astuce Windows** : si la politique d'exécution PowerShell bloque le script, exécutez :
> ```powershell
> Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass
> .\run_pipeline.ps1
> ```

### 3. Alternative manuelle (Linux / macOS / Bash)

```bash
# 1. Générer les données
python3 src/generate_data.py --rows 100000

# 2. Démarrer le cluster Spark
docker compose up -d

# 3. Soumettre le job ETL
docker exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --deploy-mode client \
  --driver-memory 512m \
  --executor-memory 512m \
  --executor-cores 2 \
  --total-executor-cores 2 \
  --conf spark.sql.shuffle.partitions=4 \
  /opt/spark/work-dir/src/etl_pipeline.py \
  --master spark://spark-master:7077 \
  --input /opt/spark/work-dir/data/raw/transactions.csv \
  --output /opt/spark/work-dir/data/processed

# 4. Arrêter le cluster
docker compose down
```

---

## Interfaces de monitoring (Web UIs)

Pendant que le cluster tourne, vous pouvez inspecter les nœuds et les exécutions Spark dans votre navigateur :

- **Spark Master Web UI** : [http://localhost:8080](http://localhost:8080) (état du cluster, workers actifs, applications terminées)
- **Spark Worker Web UI** : [http://localhost:8081](http://localhost:8081) (cœurs/mémoire utilisés, logs des exécuteurs)
- **Spark Application UI** : [http://localhost:4040](http://localhost:4040) (DAG, stages, tâches — disponible pendant l'exécution du job)

---

## Pistes d'évolution (Roadmap)

- Orchestration planifiée avec **Apache Airflow** ou **Prefect**.
- Format transactionnel **Delta Lake** ou **Apache Iceberg** (ACID, time travel, `MERGE`).
- Tests unitaires PySpark avec **`pytest`** et validation de qualité avec **Great Expectations**.
- Pipeline **CI/CD GitHub Actions** (lint `ruff`, validation `docker compose config`, tests unitaires).
- Couche de visualisation (**Streamlit**, **Metabase** ou **Power BI**) branchée sur `data/processed/`.

---

## Exemples de puces prêtes pour le CV

> - **Pipeline ETL Apache Spark conteneurisé (PySpark, Docker, PowerShell)** : conception d'un cluster Spark Master/Worker sous Docker (contraintes 1 Go RAM/nœud), génération synthétique de 100 000 transactions e-commerce avec anomalies contrôlées, nettoyage distribué (déduplication, nulls, valeurs aberrantes) et export analytique Parquet (Snappy, partitionnement Silver/Gold).
> - **Automatisation DevOps** : script PowerShell de bout en bout orchestrant génération de données, healthcheck via l'API REST Spark, soumission `spark-submit` et reporting qualité.
