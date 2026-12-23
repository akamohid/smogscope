#!/usr/bin/env bash
# Remove every SmogScope resource after grading. Asks before deleting the data bucket.
set -uo pipefail
export AWS_DEFAULT_REGION="${AWS_REGION:-us-east-1}"
BUCKET="${BUCKET:-smogscope-dl-455977}"
ACCOUNT="$(aws sts get-caller-identity --query Account --output text)"
aws scheduler delete-schedule --name smogscope-nightly
aws stepfunctions delete-state-machine --state-machine-arn "arn:aws:states:$AWS_DEFAULT_REGION:$ACCOUNT:stateMachine:smogscope-pipeline"
for f in smogscope-ingest-openaq smogscope-ingest-weather smogscope-clean-validate smogscope-publish-dashboard; do
  aws lambda delete-function --function-name "$f"; done
aws sns delete-topic --topic-arn "arn:aws:sns:$AWS_DEFAULT_REGION:$ACCOUNT:smogscope-alerts"
for t in air_clean weather_clean city_daily dq_run_log stream_events; do aws glue delete-table --database-name smogscope_db --name "$t"; done
for v in vw_city_daily_build vw_city_daily vw_dq_checks vw_kpi_who_monthly vw_kpi_wind_bands vw_kpi_lag_corr; do
  aws glue delete-table --database-name smogscope_db --name "$v"; done
aws glue delete-database --name smogscope_db
aws athena delete-work-group --work-group smogscope --recursive-delete-option
aws iam delete-role-policy --role-name smogscope-snowflake-role --policy-name read-curated; aws iam delete-role --role-name smogscope-snowflake-role
for r in smogscope-lambda-role smogscope-states-role smogscope-scheduler-role; do
  aws iam delete-role-policy --role-name "$r" --policy-name "$r-policy"; aws iam delete-role --role-name "$r"; done
read -r -p "Delete bucket $BUCKET and all its data? [y/N] " ok
[ "$ok" = y ] && aws s3 rb "s3://$BUCKET" --force
echo "Teardown finished. Budgets are kept on purpose."
