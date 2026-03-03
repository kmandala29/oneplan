# OnePlan → Databricks Ingestion Pipeline

Extracts data from **OnePlan.ai** via OData/REST API and loads it into **Databricks Delta Lake** using a Bronze → Silver → Gold medallion architecture.

## Project Structure

```
oneplan/
├── config.yaml                      # Table config, URLs, schemas
├── requirements.txt
├── oneplan_ingestion/
│   ├── auth.py                      # API key resolution (env var / Databricks secret)
│   ├── extractor.py                 # OData extraction with pagination & retries
│   ├── loader.py                    # Delta MERGE writer
│   └── pipeline.py                  # Orchestration (full & incremental)
├── notebooks/
│   ├── 01_bronze_ingestion.py       # Raw extraction → Bronze Delta tables
│   ├── 02_silver_transform.py       # Type casting, cleaning → Silver tables
│   └── 03_gold_reporting.py         # Business aggregations → Gold tables
└── tests/
    └── test_extractor.py
```

## Architecture

```
OnePlan OData API
      │
      ▼
01_bronze_ingestion   →   Bronze Delta (raw, upserted by PK)
      │
      ▼
02_silver_transform   →   Silver Delta (typed, cleaned, deduplicated)
      │
      ▼
03_gold_reporting     →   Gold Delta (portfolio_summary, resource_utilisation,
                                      financial_variance, overdue_plans)
```

## Setup

### 1. Store your API key as a Databricks secret

```bash
databricks secrets create-scope oneplan
databricks secrets put-secret oneplan oneplan-api-key
```

### 2. Edit `config.yaml`

```yaml
oneplan:
  base_url: "https://your-tenant.oneplan.ai"
databricks:
  catalog: "main"
```

### 3. Upload to Databricks Repos

Push this folder to GitHub, then add it as a Databricks Repo under `/Workspace/Repos/oneplan`.

### 4. Run notebooks in order

| Step | Notebook | Purpose |
|------|----------|---------|
| 1 | `01_bronze_ingestion` | Extract from OnePlan |
| 2 | `02_silver_transform` | Clean & type |
| 3 | `03_gold_reporting` | Aggregate for dashboards |

## Scheduling (Databricks Workflow)

Create a Workflow with three tasks chained sequentially:

```
bronze_ingest  →  silver_transform  →  gold_reporting
```

Recommended schedule: **every 4–6 hours** for incremental, **weekly Sunday** for full reload.

## Gold Tables

| Table | Description |
|-------|-------------|
| `portfolio_summary` | Plan count, overdue %, avg completion, budget vs actual by type |
| `resource_utilisation` | Booked vs committed hours, utilisation band per resource |
| `financial_variance` | Planned vs actual vs forecast cost by plan, category & period |
| `overdue_plans` | All overdue plans with owner details and days overdue |

## Running Tests Locally

```bash
pip install -r requirements.txt pytest
pytest tests/
```
