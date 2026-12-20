<#
.SYNOPSIS
    Automatise l'exécution complète du pipeline ETL Apache Spark (Docker).

.DESCRIPTION
    1. Vérifie les prérequis (Python, Docker, Docker Compose).
    2. Génère les transactions e-commerce brutes dans data/raw/transactions.csv.
    3. Démarre le cluster Spark (1 Master + 1 Worker, limités à 1 Go RAM chacun).
    4. Attend que le Worker soit connecté et prêt via l'API REST du Master.
    5. Exécute le job PySpark via spark-submit.
    6. Affiche un résumé clair des résultats Parquet générés et des Web UIs.

.PARAMETER Rows
    Nombre de transactions à générer (défaut : 100000).

.PARAMETER SkipGenerate
    Ignore la génération CSV et réutilise data/raw/transactions.csv existant.

.PARAMETER TearDown
    Arrête et supprime les conteneurs Docker à la fin du pipeline.

.EXAMPLE
    .\run_pipeline.ps1
    .\run_pipeline.ps1 -Rows 50000 -TearDown
    .\run_pipeline.ps1 -SkipGenerate
#>

[CmdletBinding()]
param(
    [int]$Rows = 100000,
    [switch]$SkipGenerate,
    [switch]$TearDown
)

$ErrorActionPreference = "Stop"
$ProjectRoot = Split-Path -Parent $MyInvocation.MyCommand.Path
Set-Location $ProjectRoot

$Stopwatch = [System.Diagnostics.Stopwatch]::StartNew()
$RawCsvPath = Join-Path $ProjectRoot "data\raw\transactions.csv"
$ProcessedDir = Join-Path $ProjectRoot "data\processed"

function Write-Banner {
    param([string]$Title)
    Write-Host ""
    Write-Host ("=" * 68) -ForegroundColor Cyan
    Write-Host "  $Title" -ForegroundColor Cyan
    Write-Host ("=" * 68) -ForegroundColor Cyan
}

function Write-Step {
    param([string]$Step, [string]$Message)
    Write-Host ""
    Write-Host "[$Step] $Message" -ForegroundColor Yellow
}

function Resolve-ComposeCommand {
    $previousPref = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    try {
        $null = & docker compose version 2>$null
        if ($LASTEXITCODE -eq 0) {
            return @("docker", "compose")
        }
    } catch { }
    finally {
        $ErrorActionPreference = $previousPref
    }

    if (Get-Command "docker-compose" -ErrorAction SilentlyContinue) {
        return @("docker-compose")
    }

    throw "Docker Compose est introuvable. Installez Docker Desktop ou le plugin docker-compose."
}

function Invoke-Compose {
    param([string[]]$Arguments)
    if ($script:ComposeCmd.Count -eq 2) {
        & $script:ComposeCmd[0] $script:ComposeCmd[1] @Arguments
    } else {
        & $script:ComposeCmd[0] @Arguments
    }
    if ($LASTEXITCODE -ne 0) {
        throw "Échec de la commande Docker Compose : $($Arguments -join ' ')"
    }
}

try {
    Write-Banner "PIPELINE ETL APACHE SPARK - AUTOMATISATION COMPLETE"

    # ------------------------------------------------------------------
    # Étape 1 : Vérification des prérequis
    # ------------------------------------------------------------------
    Write-Step "1/4" "Vérification des prérequis (Python & Docker)..."

    if (-not (Get-Command "docker" -ErrorAction SilentlyContinue)) {
        throw "Docker n'est pas installé ou absent du PATH."
    }

    $previousPref = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    $null = & docker info 2>$null
    $dockerReady = ($LASTEXITCODE -eq 0)
    $ErrorActionPreference = $previousPref
    if (-not $dockerReady) {
        throw "Le démon Docker ne répond pas. Démarrez Docker Desktop puis relancez ce script."
    }

    $script:ComposeCmd = Resolve-ComposeCommand
    Write-Host "  [OK] Docker et $($script:ComposeCmd -join ' ') sont opérationnels." -ForegroundColor Green

    if (-not $SkipGenerate) {
        if (-not (Get-Command "python" -ErrorAction SilentlyContinue)) {
            throw "Python est introuvable dans le PATH."
        }
        $previousPref = $ErrorActionPreference
        $ErrorActionPreference = "Continue"
        $null = & python -c "import pandas, faker" 2>$null
        $depsOk = ($LASTEXITCODE -eq 0)
        $ErrorActionPreference = $previousPref
        if (-not $depsOk) {
            throw "Dépendances manquantes (pandas / faker). Exécutez : pip install -r requirements.txt"
        }
        Write-Host "  [OK] Python, pandas et faker sont disponibles." -ForegroundColor Green
    }

    # ------------------------------------------------------------------
    # Étape 2 : Génération des données brutes
    # ------------------------------------------------------------------
    Write-Step "2/4" "Préparation du jeu de données e-commerce..."

    if ($SkipGenerate) {
        if (-not (Test-Path $RawCsvPath)) {
            throw "Option -SkipGenerate activée, mais $RawCsvPath est introuvable."
        }
        Write-Host "  [INFO] Génération ignorée : réutilisation de $RawCsvPath" -ForegroundColor Gray
    } else {
        & python (Join-Path $ProjectRoot "src\generate_data.py") --rows $Rows --output $RawCsvPath
        if ($LASTEXITCODE -ne 0) {
            throw "La génération des données a échoué (code $LASTEXITCODE)."
        }
        if (-not (Test-Path $RawCsvPath)) {
            throw "Le fichier attendu $RawCsvPath n'a pas été créé."
        }
    }

    # ------------------------------------------------------------------
    # Étape 3 : Démarrage du cluster Apache Spark
    # ------------------------------------------------------------------
    Write-Step "3/4" "Démarrage du cluster Docker Apache Spark (Master + Worker, 1 Go RAM max chacun)..."

    Invoke-Compose -Arguments @("up", "-d")

    Write-Host "  [INFO] Attente de la disponibilité du Master et d'au moins 1 Worker..." -ForegroundColor Gray
    $timeoutSeconds = 90
    $elapsedWait = 0
    $clusterReady = $false

    while ($elapsedWait -lt $timeoutSeconds) {
        try {
            $masterStatus = Invoke-RestMethod -Uri "http://localhost:8080/json/" -TimeoutSec 3
            if ($masterStatus.status -eq "ALIVE" -and $masterStatus.aliveworkers -ge 1) {
                $clusterReady = $true
                Write-Host ("  [OK] Cluster prêt : status={0}, workers={1}, cores={2}, mémoire={3} Mo" -f `
                    $masterStatus.status, $masterStatus.aliveworkers, $masterStatus.cores, $masterStatus.memory) -ForegroundColor Green
                break
            }
        } catch {
            # Master encore en cours d'initialisation
        }
        Start-Sleep -Seconds 3
        $elapsedWait += 3
    }

    if (-not $clusterReady) {
        throw "Le cluster Spark n'est pas devenu prêt après $timeoutSeconds s. Vérifiez les logs : docker compose logs"
    }

    # ------------------------------------------------------------------
    # Étape 4 : Soumission du job PySpark via spark-submit
    # ------------------------------------------------------------------
    Write-Step "4/4" "Exécution du job ETL via spark-submit..."

    & docker exec spark-master /opt/spark/bin/spark-submit `
        --master spark://spark-master:7077 `
        --deploy-mode client `
        --driver-memory 512m `
        --executor-memory 512m `
        --executor-cores 2 `
        --total-executor-cores 2 `
        --conf spark.sql.shuffle.partitions=4 `
        /opt/spark/work-dir/src/etl_pipeline.py `
        --master spark://spark-master:7077 `
        --input /opt/spark/work-dir/data/raw/transactions.csv `
        --output /opt/spark/work-dir/data/processed

    if ($LASTEXITCODE -ne 0) {
        throw "Le job spark-submit a échoué (code $LASTEXITCODE)."
    }

    # ------------------------------------------------------------------
    # Résumé final
    # ------------------------------------------------------------------
    $Stopwatch.Stop()
    Write-Banner "RESUME DES RESULTATS GENERES (PARQUET)"

    $expectedTables = @(
        "revenue_by_category",
        "top_10_products",
        "daily_sales",
        "transactions_clean"
    )

    foreach ($table in $expectedTables) {
        $tablePath = Join-Path $ProcessedDir $table
        if (Test-Path $tablePath) {
            $parquetFiles = Get-ChildItem -Path $tablePath -Recurse -Filter "*.parquet"
            $totalBytes = ($parquetFiles | Measure-Object -Property Length -Sum).Sum
            $sizeKb = [Math]::Round(($totalBytes / 1024), 2)
            Write-Host ("  [OK] data\processed\{0,-22} | {1,2} fichier(s) Parquet | {2,8:N2} Ko" -f `
                $table, $parquetFiles.Count, $sizeKb) -ForegroundColor Green
        } else {
            Write-Host "  [WARN] Table absente : $tablePath" -ForegroundColor DarkYellow
        }
    }

    Write-Host ""
    Write-Host ("  Durée totale du pipeline : {0:N2} s" -f $Stopwatch.Elapsed.TotalSeconds) -ForegroundColor White
    Write-Host "  Spark Master Web UI      : http://localhost:8080" -ForegroundColor Cyan
    Write-Host "  Spark Worker Web UI      : http://localhost:8081" -ForegroundColor Cyan

    if ($TearDown) {
        Write-Host ""
        Write-Host "  [INFO] Arrêt du cluster (-TearDown activé)..." -ForegroundColor Yellow
        Invoke-Compose -Arguments @("down")
        Write-Host "  [OK] Cluster arrêté proprement." -ForegroundColor Green
    } else {
        Write-Host ""
        Write-Host "  Le cluster reste actif pour inspection. Pour l'arrêter :" -ForegroundColor Gray
        Write-Host "    docker compose down" -ForegroundColor White
    }

    Write-Host ""
    Write-Banner "PIPELINE TERMINE AVEC SUCCES"
    exit 0
}
catch {
    Write-Host ""
    Write-Host "[ERREUR] $($_.Exception.Message)" -ForegroundColor Red
    Write-Host "Pour consulter les logs Spark : docker compose logs" -ForegroundColor Gray
    exit 1
}
