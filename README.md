# Analytics Engineering: document fraud

[![DBT](https://github.com/DanLeds/Analytics-Engineering/actions/workflows/dbt.yml/badge.svg)](https://github.com/DanLeds/Analytics-Engineering/actions/workflows/dbt.yml)

A dbt project on Postgres that turns raw document control events into tested, documented tables for fraud analysis.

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

## What CI checks

- SQL style with SQLFluff
- A full build with data tests, unit tests and contracts
- A second build with late and corrected events, to prove the incremental load and the history
- Metric definitions, against the database
- Naming, documentation and test coverage, with `dbt_project_evaluator`
- That dbt v2 can read the project (does not block: dbt v2 does not officially support Postgres yet)

The documentation is published from `master` after these checks pass.

## Stack

dbt 1.12, Postgres 18, MetricFlow, SQLFluff, GitHub Actions.
