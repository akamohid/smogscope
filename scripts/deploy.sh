#!/usr/bin/env bash
# Deploy SmogScope on AWS. Run from the repo root in AWS CloudShell (us-east-1).
# Safe to run again: every step creates the resource or updates it in place.
#
#   ALERT_EMAIL=you@example.com BUCKET=smogscope-dl-455977 ./scripts/deploy.sh
set -euo pipefail

REGION="${AWS_REGION:-us-east-1}"
BUCKET="${BUCKET:-smogscope-dl-455977}"
ALERT_EMAIL="${ALERT_EMAIL:?set ALERT_EMAIL}"
ACCOUNT="$(aws sts get-caller-identity --query Account --output text)"
export AWS_DEFAULT_REGION="$REGION"
BUILD="$(mktemp -d)"
say() { printf '\n== %s\n' "$*"; }
fill() { sed -e "s|\${BUCKET}|$BUCKET|g" -e "s|\${ACCOUNT}|$ACCOUNT|g" -e "s|\${REGION}|$REGION|g" "$1"; }

say "1. Budgets (zero spend alert and USD 1 alert)"
for name in smogscope-zero-spend smogscope-1usd; do
  amount=0.01; [ "$name" = smogscope-1usd ] && amount=1
  if ! aws budgets describe-budget --account-id "$ACCOUNT" --budget-name "$name" >/dev/null 2>&1; then
    aws budgets create-budget --account-id "$ACCOUNT" \
      --budget "{\"BudgetName\":\"$name\",\"BudgetLimit\":{\"Amount\":\"$amount\",\"Unit\":\"USD\"},\"TimeUnit\":\"MONTHLY\",\"BudgetType\":\"COST\"}" \
      --notifications-with-subscribers "[{\"Notification\":{\"NotificationType\":\"ACTUAL\",\"ComparisonOperator\":\"GREATER_THAN\",\"Threshold\":100,\"ThresholdType\":\"PERCENTAGE\"},\"Subscribers\":[{\"SubscriptionType\":\"EMAIL\",\"Address\":\"$ALERT_EMAIL\"}]}]" \
      && echo "created $name" || echo "could not create $name (set it in the Billing console)"
  else echo "$name already exists"; fi
done

say "2. Bucket settings, config and lifecycle"
aws s3api head-bucket --bucket "$BUCKET" 2>/dev/null || aws s3api create-bucket --bucket "$BUCKET"
aws s3api put-public-access-block --bucket "$BUCKET" --public-access-block-configuration \
  BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true
aws s3api put-bucket-lifecycle-configuration --bucket "$BUCKET" --lifecycle-configuration \
  '{"Rules":[{"ID":"expire-athena-results","Status":"Enabled","Filter":{"Prefix":"athena-results/"},"Expiration":{"Days":7}}]}'
aws s3 cp config/stations.json "s3://$BUCKET/config/stations.json"

say "3. IAM roles"
role() { # name trust policy
  if ! aws iam get-role --role-name "$1" >/dev/null 2>&1; then
    aws iam create-role --role-name "$1" --assume-role-policy-document "$(fill "$2")" >/dev/null
    echo "created role $1"; NEW_ROLE=1
  fi
  aws iam put-role-policy --role-name "$1" --policy-name "$1-policy" --policy-document "$(fill "$3")"
}
NEW_ROLE=0
role smogscope-lambda-role aws/iam/trust_lambda.json aws/iam/policy_lambda.json
role smogscope-states-role aws/iam/trust_states.json aws/iam/policy_states.json
role smogscope-scheduler-role aws/iam/trust_scheduler.json aws/iam/policy_scheduler.json
[ "$NEW_ROLE" = 1 ] && { echo "waiting for new roles to be usable"; sleep 12; }

say "4. Lambda functions"
PANDAS_LAYER="$(aws ssm get-parameter --name /aws/service/aws-sdk-pandas/py3.12/x86_64/layer-arn \
  --query Parameter.Value --output text 2>/dev/null || true)"
if [ -z "$PANDAS_LAYER" ] || [ "$PANDAS_LAYER" = None ]; then
  PANDAS_LAYER="$(aws ssm get-parameters-by-path --path /aws/service/aws-sdk-pandas --recursive \
    --query "Parameters[?contains(Name,'py3.12/x86_64/layer-arn')].Value" --output text | tr '\t' '\n' | sort -V | tail -1)"
fi
echo "pandas layer: $PANDAS_LAYER"
LAMBDA_ROLE="arn:aws:iam::$ACCOUNT:role/smogscope-lambda-role"
fn() { # name folder memory timeout [layer]
  local zip="$BUILD/$1.zip"
  (cd "aws/lambdas/$2" && zip -qr "$zip" . -x 'test_*' '__pycache__/*')
  if aws lambda get-function --function-name "$1" >/dev/null 2>&1; then
    aws lambda update-function-code --function-name "$1" --zip-file "fileb://$zip" >/dev/null
    aws lambda wait function-updated --function-name "$1"
    aws lambda update-function-configuration --function-name "$1" --memory-size "$3" --timeout "$4" \
      --environment "Variables={BUCKET=$BUCKET,WORKGROUP=smogscope}" ${5:+--layers "$5"} >/dev/null
    echo "updated $1"
  else
    aws lambda create-function --function-name "$1" --runtime python3.12 --handler app.handler \
      --role "$LAMBDA_ROLE" --zip-file "fileb://$zip" --memory-size "$3" --timeout "$4" \
      --environment "Variables={BUCKET=$BUCKET,WORKGROUP=smogscope}" ${5:+--layers "$5"} \
      --tags project=smogscope >/dev/null
    echo "created $1"
  fi
  aws lambda wait function-active-v2 --function-name "$1"
}
[ -f aws/lambdas/publish_dashboard/chart.umd.js ] || curl -sSfL \
  https://cdn.jsdelivr.net/npm/chart.js@4.4.1/dist/chart.umd.js -o aws/lambdas/publish_dashboard/chart.umd.js
fn smogscope-ingest-openaq ingest_openaq 256 900
fn smogscope-ingest-weather ingest_weather 256 120
fn smogscope-clean-validate clean_validate 1536 900 "$PANDAS_LAYER"
fn smogscope-publish-dashboard publish_dashboard 256 300

say "5. Glue database, Athena workgroup, tables and views"
aws glue get-database --name smogscope_db >/dev/null 2>&1 || \
  aws glue create-database --database-input Name=smogscope_db,Description=SmogScope
aws athena get-work-group --work-group smogscope >/dev/null 2>&1 || \
  aws athena create-work-group --name smogscope --configuration \
  "ResultConfiguration={OutputLocation=s3://$BUCKET/athena-results/},EnforceWorkGroupConfiguration=true,BytesScannedCutoffPerQuery=104857600"
athena_file() { python3 scripts/run_athena.py --workgroup smogscope --file <(fill "$1"); }
athena_file aws/athena/01_tables.sql
athena_file aws/athena/02_views.sql

say "6. SNS alert topic"
TOPIC="$(aws sns create-topic --name smogscope-alerts --query TopicArn --output text)"
if ! aws sns list-subscriptions-by-topic --topic-arn "$TOPIC" --query "Subscriptions[].Endpoint" --output text | grep -q "$ALERT_EMAIL"; then
  aws sns subscribe --topic-arn "$TOPIC" --protocol email --notification-endpoint "$ALERT_EMAIL" >/dev/null
  echo "confirmation email sent to $ALERT_EMAIL (click the link in it)"
fi

say "7. Step Functions state machine"
SM_ARN="arn:aws:states:$REGION:$ACCOUNT:stateMachine:smogscope-pipeline"
fill aws/stepfunctions/pipeline.asl.json > "$BUILD/asl.json"
if aws stepfunctions describe-state-machine --state-machine-arn "$SM_ARN" >/dev/null 2>&1; then
  aws stepfunctions update-state-machine --state-machine-arn "$SM_ARN" --definition "file://$BUILD/asl.json" >/dev/null
  echo "updated smogscope-pipeline"
else
  aws stepfunctions create-state-machine --name smogscope-pipeline --definition "file://$BUILD/asl.json" \
    --role-arn "arn:aws:iam::$ACCOUNT:role/smogscope-states-role" --tags key=project,value=smogscope >/dev/null
  echo "created smogscope-pipeline"
fi

say "8. Nightly schedule (02:00 Pakistan time)"
SCHED_ARGS=(--name smogscope-nightly --schedule-expression "cron(0 2 * * ? *)" --schedule-expression-timezone Asia/Karachi
  --flexible-time-window Mode=OFF
  --target "{\"Arn\":\"$SM_ARN\",\"RoleArn\":\"arn:aws:iam::$ACCOUNT:role/smogscope-scheduler-role\",\"Input\":\"{}\"}")
if aws scheduler get-schedule --name smogscope-nightly >/dev/null 2>&1; then
  aws scheduler update-schedule "${SCHED_ARGS[@]}" >/dev/null; echo "updated smogscope-nightly"
else
  aws scheduler create-schedule "${SCHED_ARGS[@]}" >/dev/null; echo "created smogscope-nightly"
fi

say "9. Live alerts (Kafka batches in raw/stream/ rebuild the dashboard)"
BUCKET="$BUCKET" ./scripts/live_alerts.sh

say "Done. Backfill and first run:"
echo "  ./scripts/run_pipeline.sh 2025-06-15 $(date -u +%F)"
