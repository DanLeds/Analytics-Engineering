#!/usr/bin/env bash
# Copies the synthetic source tables from the local Postgres to BigQuery, dataset ae_raw.
# Safe to run again: each table is replaced as a whole. Works without a billing account.
# Usage: BQ_PROJECT=<project> bigquery/load_synthetic_data.sh
set -euo pipefail

: "${BQ_PROJECT:?Set BQ_PROJECT to the id of your Google Cloud project}"
location="${BQ_LOCATION:-EU}"
dataset="${BQ_RAW_DATASET:-ae_raw}"
cd "$(dirname "$0")/.."

tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT

bq_cli() { bq --quiet --project_id="$BQ_PROJECT" --location="$location" "$@"; }

load() {
    local table="$1" columns="$2" schema="$3"
    # One JSON object per line: keeps nulls and empty strings as they are
    docker compose exec -T postgres psql -U "${DBT_USER:-postgres}" -d postgres -qAt -v ON_ERROR_STOP=1 \
        -c "select row_to_json(t) from (select $columns from public.$table) as t" > "$tmp/$table.json"
    bq_cli load --replace --source_format=NEWLINE_DELIMITED_JSON "$dataset.$table" "$tmp/$table.json" "$schema"
    echo "$dataset.$table: $(wc -l < "$tmp/$table.json") rows"
}

bq_cli mk --force --dataset "${BQ_PROJECT}:${dataset}"
load raw_document_creations '*' \
    id:STRING,document_id:STRING,channel_id:STRING,acquisition_type:STRING,document_subtype:STRING,document_type:STRING,event_date:DATE,recorded_at:TIMESTAMP
# The JSON columns are loaded as text, like the unit test inputs: BigQuery cannot cast a string to JSON
load raw_document_controls \
    'id, document_id, controls::text, document_faces::text, applied_status, event_date, score_category, recorded_at' \
    id:STRING,document_id:STRING,controls:STRING,document_faces:STRING,applied_status:STRING,event_date:DATE,score_category:STRING,recorded_at:TIMESTAMP
