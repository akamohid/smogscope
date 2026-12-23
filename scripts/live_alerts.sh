#!/usr/bin/env bash
# Rebuild the dashboard every time the Kafka consumer drops a batch into raw/stream/.
# Safe to run more than once. Costs nothing extra on the free plan: S3 events are free,
# and each rebuild is one short Lambda run plus a few small Athena queries.
set -euo pipefail
BUCKET="${BUCKET:-smogscope-dl-455977}"
FN="smogscope-publish-dashboard"
ACCOUNT="$(aws sts get-caller-identity --query Account --output text)"
FN_ARN="$(aws lambda get-function --function-name "$FN" --query Configuration.FunctionArn --output text)"

# let S3 call the Lambda (ignore the error if the permission is already there)
aws lambda add-permission --function-name "$FN" --statement-id s3-stream-trigger \
  --action lambda:InvokeFunction --principal s3.amazonaws.com \
  --source-arn "arn:aws:s3:::$BUCKET" --source-account "$ACCOUNT" >/dev/null 2>&1 || true

cat > /tmp/smogscope-notify.json <<JSON
{
  "LambdaFunctionConfigurations": [
    {
      "Id": "smogscope-live-alerts",
      "LambdaFunctionArn": "$FN_ARN",
      "Events": ["s3:ObjectCreated:*"],
      "Filter": {"Key": {"FilterRules": [
        {"Name": "prefix", "Value": "raw/stream/"},
        {"Name": "suffix", "Value": ".json"}
      ]}}
    }
  ]
}
JSON
aws s3api put-bucket-notification-configuration --bucket "$BUCKET" \
  --notification-configuration file:///tmp/smogscope-notify.json
echo "live alerts on: every new batch in s3://$BUCKET/raw/stream/ now rebuilds the dashboard"
