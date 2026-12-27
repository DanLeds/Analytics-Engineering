# Analytics Engineering: document fraud

[![DBT](https://github.com/DanLeds/Analytics-Engineering/actions/workflows/dbt.yml/badge.svg)](https://github.com/DanLeds/Analytics-Engineering/actions/workflows/dbt.yml)

A dbt project that turns raw document control events into tested, documented tables for fraud analysis.
It runs on Postgres and on BigQuery, with the same results.

**[Browse the documentation and lineage](https://danleds.github.io/Analytics-Engineering/)**

All data in this repository is synthetic: no real person, document or client.

## The question it answers

When someone subscribes to a service, their documents go through automatic controls (dates, addresses, names, bank details).
Which documents fail, on which control, through which channel, and is it getting worse?

## How it is built

```mermaid
flowchart LR
    creations[(raw_document_creations)] --> stg_document_creations --> int_document_creations_latest --> int_document_controls_enriched
    controls[(raw_document_controls)] --> stg_document_controls --> int_document_controls_enriched
    int_document_controls_enriched --> fct_document_controls
    int_document_controls_enriched --> fct_control_results_monthly
    int_document_controls_enriched --> fct_control_results_by_dimension
    int_document_controls_enriched --> fct_control_score_trends
    int_document_controls_enriched --> int_document_controls_scored
    int_document_controls_scored --> fct_control_scores
    int_document_controls_scored --> fct_control_scores_summary --> fct_control_scores_history
```

| Choice | Why |
|---|---|
| One KO makes the document KO, otherwise the most recent control decides | A later OK must not hide a failed control. The rule lives in one macro, `document_status` |
| One row per control, whatever the number of controls in an event | A KO listed in second position counts as much as the first |
| Incremental load that reloads the last 3 days | Late and corrected events are picked up without reading everything again |
| Daily snapshot protected from `--full-refresh` | History cannot be rebuilt from the sources |
| Contracts on every mart | A renamed or retyped column fails the build, not the dashboard |
| One SQL for both engines | Models use standard SQL. What differs is in one file, `macros/portability.sql` |
| Metrics defined next to the model | The KO rate has one definition, whatever the breakdown |

## Run it locally

Needs Docker and Python 3.13. The database starts with synthetic data.

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
docker compose up -d --wait
cd document_fraud
dbt deps
dbt build
```

Query a metric, by any dimension:

```bash
mf query --metrics controlled_documents,ko_rate --group-by control__control_score
```

`docker compose down -v` resets the database.

## Run it on BigQuery

Works in the free BigQuery sandbox, without a billing account. Needs the [gcloud CLI](https://cloud.google.com/sdk/docs/install),
a Google Cloud project, and the local database above, which provides the synthetic data. From the root of the repository:

```bash
pip install -r requirements-bigquery.txt
gcloud auth login                       # for the loading script
gcloud auth application-default login   # for dbt
export BQ_PROJECT=<your-project>
bigquery/load_synthetic_data.sh
cd document_fraud
dbt build --target bigquery
```

The source tables go to the dataset `ae_raw`, the models to `ae_analytics`.

Checked by hand on 2026-12-27: every table and view was identical to Postgres after a first load, then after late,
corrected and removed controls, and so were the four metrics after this second load. Only `created_at`, the time of the
calculation, was left out.

Two things work differently:

- **Incremental models replace whole days**, because the sandbox does not allow row updates. If the date of an event
  is corrected, the event appears twice: the uniqueness test fails, and `dbt build --target bigquery --full-refresh` repairs it.
- **Partitions use a day number, not a date.** The sandbox silently drops date partitions older than 60 days.
  It also deletes every table 60 days after its creation, snapshots included.

## What CI checks

- SQL style with SQLFluff
- A full build with data tests, unit tests and contracts
- A second build with late and corrected events, to prove the incremental load and the history
- Metric definitions, against the database
- That the project compiles for BigQuery, first load and incremental load, with no Postgres-only SQL left. CI has no access to Google Cloud, so it does not check the results there
- Naming, documentation and test coverage, with `dbt_project_evaluator`
- That dbt v2 can read the project (does not block: dbt v2 does not officially support Postgres yet)

The documentation is published from `master` after these checks pass.

## Stack

dbt 1.12, Postgres 18, BigQuery, MetricFlow, SQLFluff, GitHub Actions.
