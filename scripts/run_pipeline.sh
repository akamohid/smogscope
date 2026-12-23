#!/usr/bin/env bash
# Start the pipeline and wait for it to finish.
#   ./scripts/run_pipeline.sh                      nightly window (last 5 days)
#   ./scripts/run_pipeline.sh 2024-10-01 2026-12-21 backfill a date range
set -euo pipefail
export AWS_DEFAULT_REGION="${AWS_REGION:-us-east-1}"
ACCOUNT="$(aws sts get-caller-identity --query Account --output text)"
SM="arn:aws:states:$AWS_DEFAULT_REGION:$ACCOUNT:stateMachine:smogscope-pipeline"
INPUT='{}'
[ $# -eq 2 ] && INPUT="{\"start\":\"$1\",\"end\":\"$2\"}"
EXEC="$(aws stepfunctions start-execution --state-machine-arn "$SM" --input "$INPUT" --query executionArn --output text)"
echo "started ${EXEC##*:} with input $INPUT"
while true; do
  STATUS="$(aws stepfunctions describe-execution --execution-arn "$EXEC" --query status --output text)"
  [ "$STATUS" != RUNNING ] && break
  printf '.'; sleep 10
done
echo; echo "status: $STATUS"
aws stepfunctions describe-execution --execution-arn "$EXEC" --query output --output text | python3 -m json.tool 2>/dev/null | head -60 || true
[ "$STATUS" = SUCCEEDED ]
