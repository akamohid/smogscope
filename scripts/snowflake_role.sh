#!/usr/bin/env bash
# Create the read-only IAM role Snowflake uses to read curated/ (no access keys involved).
# Take both values from DESC INTEGRATION S3_SMOGSCOPE in Snowflake:
#   ./scripts/snowflake_role.sh <STORAGE_AWS_IAM_USER_ARN> <STORAGE_AWS_EXTERNAL_ID>
set -euo pipefail
SF_USER_ARN="$1"; EXTERNAL_ID="$2"
BUCKET="${BUCKET:-smogscope-dl-455977}"
TRUST=$(cat <<E
{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"$SF_USER_ARN"},
 "Action":"sts:AssumeRole","Condition":{"StringEquals":{"sts:ExternalId":"$EXTERNAL_ID"}}}]}
E
)
POLICY=$(cat <<E
{"Version":"2012-10-17","Statement":[
 {"Effect":"Allow","Action":["s3:GetObject","s3:GetObjectVersion"],"Resource":"arn:aws:s3:::$BUCKET/curated/*"},
 {"Effect":"Allow","Action":["s3:ListBucket","s3:GetBucketLocation"],"Resource":"arn:aws:s3:::$BUCKET",
  "Condition":{"StringLike":{"s3:prefix":["curated/*"]}}}]}
E
)
if aws iam get-role --role-name smogscope-snowflake-role >/dev/null 2>&1; then
  aws iam update-assume-role-policy --role-name smogscope-snowflake-role --policy-document "$TRUST"
else
  aws iam create-role --role-name smogscope-snowflake-role --assume-role-policy-document "$TRUST" >/dev/null
fi
aws iam put-role-policy --role-name smogscope-snowflake-role --policy-name read-curated --policy-document "$POLICY"
echo "role ready: arn:aws:iam::$(aws sts get-caller-identity --query Account --output text):role/smogscope-snowflake-role"
