# Kloud Kart History and Promotions

A PySpark batch pipeline that processes two years of Kloud Kart's shopper activity and orders, applies Finance corrections and publishes curated Apache Iceberg tables for promotion reporting.

## Prerequisites

- Docker Desktop with Docker Compose
- PowerShell
- Internet access during initial setup
- Sufficient disk space for the generated history and warehouse

Run all commands from the project root.

## 1. Configure the environment

Create your local environment file.

```powershell
if (-not (Test-Path ".env")) {
    Copy-Item ".env.example" ".env"
}
```

Open `.env`, set `COHORT=cohort_1` and provide your own `JUPYTER_TOKEN`.

Keep the supplied resource limits unchanged.

## 2. Start the services

```powershell
docker compose --profile history up -d
docker compose --profile history ps
```

| Service | Address |
|---|---|
| JupyterLab | http://localhost:8888 |
| Spark History Server | http://localhost:18080 |

## 3. Generate the historical data

```powershell
docker compose exec spark bash -c 'python /home/jovyan/tools/generate_history.py --cohort "$COHORT" --out /home/jovyan/data/history'
```

Run this once. Skip this step if the historical exports already exist.

## 4. Build the curated tables

```powershell
docker compose run --rm spark python `
    /home/jovyan/work/jobs/run_pipeline.py full --live
```

This builds all nine curated tables, applies Finance corrections, calculates promotion performance and validates the published records.

The full rebuild target is under 20 minutes.

## 5. Verify the promotion results

```powershell
docker compose run --rm spark python `
    /home/jovyan/work/jobs/run_pipeline.py verify --live
```

The verification independently recalculates the promotion results and compares them with the published table.

## 6. Reprocess a single month

Prepare the source manifest once before the first monthly reprocessing.

```powershell
docker compose run --rm spark python `
    /home/jovyan/work/jobs/run_pipeline.py manifest --live
```

Preview the selected month without publishing changes.

```powershell
docker compose run --rm spark python `
    /home/jovyan/work/jobs/run_pipeline.py month 2025-03 --live
```

After reviewing the preview, apply the replacement.

```powershell
docker compose run --rm spark python `
    /home/jovyan/work/jobs/run_pipeline.py month 2025-03 --apply --live
```

Replace `2025-03` with any business month from `2024-10` to `2026-09`.

The monthly replacement target is under three minutes.

## 7. View the results

Run the following queries through a Spark SQL session configured with the supplied Iceberg catalog.

```sql
SHOW TABLES IN lake.curated;
```

```sql
SELECT *
FROM lake.curated.fact_promotion_performance
ORDER BY promo_code;
```

Expected results for `cohort_1` include:

| Measure | Expected records |
|---|---:|
| Accepted shopper events | 107,493,310 |
| Original order-line versions | 5,310,290 |
| Corrected order lines | 5,089,479 |
| Finance instructions | 1,891 |
| Products | 1,200 |
| Promotions | 74 |

## 8. Stop the environment

```powershell
docker compose --profile history stop
```

Restart using the command in Step 2.

The historical exports and curated tables remain in persistent Docker volumes.

Do not use `docker compose down -v` unless you intend to remove the stored data.

## Documentation

| Document | Description |
|---|---|
| [Data findings](work/docs/data_findings.md) | Source problems and reconciliation |
| [Architecture decisions](work/docs/decisions/) | Design decisions and trade-offs |
| [Runtime report](work/docs/runtime_report.md) | Benchmarks, tuning and performance |
| [Client memo](work/docs/client_memo.md) | Business findings and recommendations |
| [Improvement](work/docs/improvement.md) | Interactive promotion scorecard |
| [Recovery runbook](work/docs/runbooks/recovery.md) | Failure recovery and safe reprocessing |
| [Module 5B handover](work/docs/module_5b_handover.md) | Historical baseline and downstream integration |
| [Postmortems](work/docs/postmortems/) | Incident drill reviews |

If a pipeline operation fails, follow the recovery runbook before retrying.