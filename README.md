# Manufacturing Production & Quality Analytics

End-to-end data engineering project on **Databricks**: four raw CSV files are ingested, cleaned, validated and aggregated into analytics tables using the **Medallion Architecture**, orchestrated with **Databricks Workflows** and reported through an **AI/BI Dashboard**.

**Stack:** Databricks · PySpark · Delta Lake · Lakeflow Spark Declarative Pipelines (SDP) · Auto Loader · Databricks Workflows · AI/BI Dashboard

![Architecture](images/diagrams/02_solution_architecture.png)

## Business problem

A manufacturer keeps machine, production, quality and downtime data in separate files, and teams combine them by hand. The source data can contain missing IDs, duplicate records, invalid quantities and dates, defective units greater than inspected units, and invalid downtime durations. I built this pipeline to make that preparation repeatable and to produce metrics the business can trust.

| Data issue | Business impact |
|---|---|
| Missing machine or production IDs | Records cannot be connected |
| Duplicate production records | Production metrics are overstated |
| Inconsistent factory and product names | Reporting becomes unreliable |
| Invalid quantities, dates and timestamps | Calculations and time-based reports break |
| Defective units > inspected units | Quality metrics become inaccurate |
| Invalid downtime duration | Downtime reporting becomes unreliable |

## Architecture

```
4 CSV files → Bronze → Silver (Valid + Rejected) → Gold → Lakeflow SDP → Workflows → AI/BI Dashboard
```

![Medallion layers](images/diagrams/03_medallion_layers.png)

| Layer | What happens | Tables |
|---|---|---|
| Bronze | Auto Loader ingests raw CSVs as strings, adds `ingestion_timestamp` and `source_file_name` | `bronze_machines`, `bronze_production`, `bronze_quality_inspections`, `bronze_machine_downtime` |
| Silver | Trim and standardise, cast types, validate rules, split valid vs rejected | `silver_<entity>_validated`, `silver_<entity>`, `silver_<entity>_rejected` |
| Gold | Aggregated tables for reporting | `gold_daily_production`, `gold_machine_performance`, `gold_quality_analysis`, `gold_downtime_analysis` |

## Repository structure

```
Manufacturing_Analytics_ETL_SDP/
├── data/                              # Source CSVs
│   ├── machines.csv
│   ├── production.csv
│   ├── quality_inspections.csv
│   └── machine_downtime.csv
├── pipeline/                          # Lakeflow SDP source files
│   ├── Bronze_manufacturing.py        # Auto Loader streaming tables
│   ├── Silver_manufacturing.py        # Cleansing, validation, valid/rejected split
│   ├── gold_daily_production.py
│   ├── gold_machine_performance.py
│   ├── gold_quality_analysis.py
│   └── gold_downtime_analysis.py
├── docs/
│   ├── source_profiling.py.ipynb      # Run before the pipeline
│   └── manufacturing_validation.py.ipynb  # Post-pipeline row-count check (Workflow task 2)
├── dashboard/                         # Exported AI/BI dashboard (PDF)
└── images/                            # Pipeline screenshots, diagrams, dashboard pages
```

## Source data

| File | Rows | Description |
|---|---:|---|
| `machines.csv` | 12 | Machine master (factory, line, type, ideal units/hour) |
| `production.csv` | 1,000 | Production runs per machine, product and shift |
| `quality_inspections.csv` | 1,000 | Inspected / defective / good units per run |
| `machine_downtime.csv` | 1,266 | Downtime events with reason |

Relationships: `machines.machine_id → production.machine_id`, `production.production_id → quality_inspections.production_id`, `production.production_id → machine_downtime.production_id`, `machines.machine_id → machine_downtime.machine_id`.

![Relationships](images/diagrams/01_dataset_relationships.png)

## Bronze: raw ingestion

Raw copy of the source. All columns stay as strings, nothing is trimmed or fixed.

![Bronze ingestion](images/diagrams/04_bronze_ingestion_flow.png)

![Bronze pipeline](images/manufacturing_bronze.png)

Code: [`pipeline/Bronze_manufacturing.py`](pipeline/Bronze_manufacturing.py)

## Silver: cleansing and validation

Every source follows the same pattern: one validated staging table with a `record_status`, then a valid table and a rejected table built from it. The cleaning logic is written once.

![Silver pattern](images/diagrams/05_silver_pattern.png)

![Silver pipeline](images/manufacturing_silver.png)

**Data-quality rules**

- **Machines:** IDs/names not empty, valid installation date, non-negative capacity, unique `machine_id`
- **Production:** IDs not empty, valid date/timestamps, non-negative quantities and minutes, `production_end > production_start`, unique `production_id`
- **Quality:** `inspected_units > 0`, no negatives, `defective ≤ inspected`, `inspected = defective + good`, unique `inspection_id`
- **Downtime:** valid timestamps, `downtime_end > downtime_start`, non-negative minutes, recognised boolean, unique `downtime_id`

Each failed rule is recorded in `validation_reason`; rejected rows go to the `*_rejected` tables with `rejected_timestamp`. All occurrences of a duplicate key are rejected.

**Reconciliation:** `Bronze records = Valid records + Rejected records`, checked for all four sources.

Code: [`pipeline/Silver_manufacturing.py`](pipeline/Silver_manufacturing.py)

## Gold: analytics tables

![Silver to Gold lineage](images/diagrams/06_silver_to_gold_lineage.png)

| Table | Purpose | Code |
|---|---|---|
| `gold_daily_production` | Daily output by factory, product and category | [`gold_daily_production.py`](pipeline/gold_daily_production.py) |
| `gold_machine_performance` | Output, runtime and downtime per machine | [`gold_machine_performance.py`](pipeline/gold_machine_performance.py) |
| `gold_quality_analysis` | Defects by product and defect type | [`gold_quality_analysis.py`](pipeline/gold_quality_analysis.py) |
| `gold_downtime_analysis` | Downtime by machine and reason | [`gold_downtime_analysis.py`](pipeline/gold_downtime_analysis.py) |

| Metric | Definition |
|---|---|
| Output vs ideal % | Actual units ÷ ideal units × 100 |
| Defect rate % | Defective units ÷ inspected units × 100 |
| Total production / downtime | Sum of `units_produced` / `downtime_minutes` |
| Total run minutes | Sum of `run_minutes` |

## Pipeline and orchestration

All Bronze, Silver and Gold definitions live in one Lakeflow SDP pipeline, which resolves the dependencies automatically.

![Pipeline dependency graph](images/diagrams/07_pipeline_dependency_graph.png)

![Full pipeline run](images/manufacturing_full_pipeline.png)

The `manufacturing_analytics_workflow` job runs the pipeline, then the validation notebook, then confirms success.

![Workflow](images/diagrams/08_workflow_tasks.png)

## How to run

1. **Create catalog, schemas and volume** in a Databricks SQL cell:
   ```sql
   CREATE CATALOG IF NOT EXISTS manufacturing;
   CREATE SCHEMA IF NOT EXISTS manufacturing.default;
   CREATE SCHEMA IF NOT EXISTS manufacturing.manufacturing_schema;
   CREATE VOLUME IF NOT EXISTS manufacturing.manufacturing_schema.landing;
   ```
2. **Upload the four CSVs** from `data/` to `/Volumes/manufacturing/manufacturing_schema/landing/`.
3. *(Optional)* Run `docs/source_profiling.py.ipynb` to profile the files.
4. **Create the pipeline**: Jobs & Pipelines → Create Pipeline → name `Manufacturing Production & Quality Analytics`, language Python, catalog `manufacturing`, schema `default`, add all files from `pipeline/` as source files, triggered mode, then start it.
5. **Create the workflow**: Jobs & Pipelines → Create Job `manufacturing_analytics_workflow`: Task 1 = pipeline, Task 2 = `docs/manufacturing_validation.py.ipynb` (run only if Task 1 succeeds). Add a schedule after testing.
6. **Build the dashboard**: AI/BI Dashboard on the four `gold_*` tables (three pages, see below).
7. **Validate**: check row counts and Bronze = Valid + Rejected for each source.

> Dates are expected as `yyyy-MM-dd` and timestamps as `yyyy-MM-dd HH:mm:ss`. Change the parsing patterns in `Silver_manufacturing.py` if your files differ.

## Dashboard

Three pages built on the Gold tables. Filters: production date, factory, product category, machine, production line, defect type, downtime reason. Full export: [`dashboard/`](dashboard/).

![Dashboard layout](images/diagrams/09_dashboard_layout.png)

**Page 1: Production Overview**

![p1](images/dashboard/page1_production_overview.png)

**Page 2: Machine Performance**

![p2](images/dashboard/page2_machine_performance.png)

**Page 3: Quality & Downtime**

![p3](images/dashboard/page3_quality_downtime.png)

### Headline results (full dataset)

| Metric | Value |
|---|---|
| Units produced | 629.93K |
| Ideal units | 716.03K |
| Output vs ideal | 87.98% |
| Production runs | 1,000 |
| Machines | 12 |
| Total run minutes | 431.93K |
| Total downtime | 18.1K minutes |
| Inspected units | 629.93K |
| Defective units | 18.57K |
| Defect rate | 2.95% |

## Business questions answered

| Question | Source |
|---|---|
| Units produced, output vs ideal, top factory, top product category | `gold_daily_production` |
| Top machine, highest-downtime machines | `gold_machine_performance` |
| Overall defect rate, most frequent defect type, products with most defects | `gold_quality_analysis` |
| Major downtime reasons | `gold_downtime_analysis` |
| Rejected record count, Bronze → Silver reconciliation | Silver `*_rejected` tables, Bronze vs Silver counts |

## Assumptions

`machine_id`, `production_id`, `inspection_id` and `downtime_id` are unique; files are appended to the landing volume; Power BI can replace the AI/BI Dashboard if required.
